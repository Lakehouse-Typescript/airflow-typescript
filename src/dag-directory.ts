import { createHash, randomUUID } from 'node:crypto';
import { chmod, lstat, mkdir, readdir, readFile, rename, rm, stat, writeFile } from 'node:fs/promises';
import { createRequire } from 'node:module';
import { basename, extname, isAbsolute, relative, resolve, sep } from 'node:path';
import { pathToFileURL } from 'node:url';
import { gunzip, gzip } from 'node:zlib';
import { minimatch } from 'minimatch';
import {
  DAG_MODULE_EXTENSIONS, getDagDiscoverySafeMode, getDagIgnoreFileSyntax, getDagVersionInflationCheckLevel,
  getYamlDagExtensions, getYamlDagsEnabled,
} from './config.js';
import { DAG } from './dag.js';
import { getParsingContext, runWithParsingContext } from './parsing-context.js';
import type { AirflowParsingContext } from './parsing-context.js';
import type { DagWarningInput } from './dag-warnings.js';
import { getRuntimeVaryingValueMessage } from './runtime-varying-checker.js';
import type { Task } from './task.js';
import { isYamlDagFile, mightContainYamlDag, parseYamlDags } from './yaml-dag.js';
import { validateTeamName } from './team-ownership.js';

export interface LoadedDag {
  readonly dag: DAG;
  readonly sourceFile: string;
  readonly sourceLanguage?: string | null;
  readonly parsedAt: Date;
  readonly bundleName?: string | null;
  readonly bundleVersion?: string | null;
}

export interface DagBundleSnapshot {
  readonly bundleName: string;
  readonly bundleVersion: string;
  readonly archive: string;
  readonly teamName?: string;
}

export interface DagTaskSourceDescriptor {
  readonly dagId: string;
  readonly sourceRoot: string;
  readonly bundleCacheDir: string;
  readonly bundleName: string;
  readonly bundleVersion: string;
}

export interface DagDirectorySnapshot {
  readonly sourceRoot: string;
  readonly filePaths: readonly string[];
  readonly dags: readonly LoadedDag[];
  readonly importErrors?: readonly DagImportError[];
  readonly warnings?: readonly DagWarningInput[];
  readonly bundle?: DagBundleSnapshot | null;
}

export interface DagImportError {
  readonly relativeFileloc: string;
  readonly message: string;
  readonly stack: string | null;
}

export interface DagSource {
  readonly bundleName?: string;
  load(): Promise<DagDirectorySnapshot>;
  loadVersion?(bundle: DagBundleSnapshot): Promise<DagDirectorySnapshot>;
  requestFileReparse?(relativeFileloc: string): void;
}

export interface DagDirectorySourceOptions {
  readonly rootDir: string;
  readonly bundleName?: string;
  readonly teamName?: string;
  readonly bundleCacheDir?: string;
  readonly excludePaths?: readonly string[];
  readonly onError?: (error: unknown, sourceFile: string) => void;
}

interface DagFileCacheEntry {
  readonly fingerprint: string;
  readonly parsedAt: Date;
  readonly dags: readonly DAG[];
  readonly sourceLanguage: 'javascript' | 'typescript' | 'yaml';
  readonly runtimeVaryingValueMessage: string | null;
}

let tsxEsmLoaderRegistration: Promise<void> | undefined;
const requireFromHere = createRequire(import.meta.url);
const taskSourceDescriptors = new WeakMap<Task<unknown>, DagTaskSourceDescriptor>();
const dagSourceDescriptors = new WeakMap<DAG, DagTaskSourceDescriptor>();

export function getDagSourceDescriptor(dag: DAG): DagTaskSourceDescriptor | null {
  return dagSourceDescriptors.get(dag) ?? null;
}

export function getDagTaskSourceDescriptor(task: Task<unknown>): DagTaskSourceDescriptor | null {
  return taskSourceDescriptors.get(task) ?? null;
}

export function registerDagSourceDescriptor(
  dag: DAG,
  descriptor: DagTaskSourceDescriptor,
): void {
  if (descriptor.dagId !== dag.dagId) {
    throw new TypeError('DAG source descriptor ID must match its DAG.');
  }
  dagSourceDescriptors.set(dag, descriptor);
  for (const task of dag.tasks) {
    taskSourceDescriptors.set(task, descriptor);
  }
}

export class DagDirectorySource implements DagSource {
  readonly rootDir: string;
  readonly bundleName: string;
  readonly teamName: string | undefined;
  readonly #bundleCacheDir: string;
  readonly #excludePaths: ReadonlySet<string>;
  readonly #onError: (error: unknown, sourceFile: string) => void;
  readonly #immutableSnapshot: boolean;
  readonly #fileCache = new Map<string, DagFileCacheEntry>();
  readonly #reportedFileErrors = new Map<string, string>();
  readonly #fileErrors = new Map<string, { readonly message: string; readonly stack: string | null }>();
  readonly #requestedFileReparses = new Set<string>();
  #bundleParser: DagDirectorySource | null = null;
  #latestSnapshot: DagDirectorySnapshot | null = null;

  constructor(options: DagDirectorySourceOptions, immutableSnapshot = false) {
    if (options.rootDir.trim().length === 0) {
      throw new TypeError('DAG source directory must not be empty.');
    }
    this.rootDir = resolve(options.rootDir);
    this.bundleName = options.bundleName ?? 'dags-folder';
    if (options.teamName !== undefined) validateTeamName(options.teamName);
    this.teamName = options.teamName;
    this.#bundleCacheDir = resolve(this.rootDir, options.bundleCacheDir ?? '.airflow-ts/bundles');
    if (this.bundleName.trim().length === 0 || this.bundleName.length > 250) {
      throw new TypeError('DAG bundle name must be from 1 through 250 characters.');
    }
    if (isWithinPath(this.#bundleCacheDir, this.rootDir)) {
      throw new TypeError('DAG bundle cache directory must not contain the DAG source directory.');
    }
    this.#excludePaths = new Set([
      this.#bundleCacheDir,
      ...(options.excludePaths ?? []).flatMap((path) => {
        const absolutePath = resolve(this.rootDir, path);
        return [absolutePath, absolutePath + '-wal', absolutePath + '-shm'];
      }),
    ]);
    this.#onError = options.onError ?? reportDagFileError;
    this.#immutableSnapshot = immutableSnapshot;
  }

  async load(): Promise<DagDirectorySnapshot> {
    if (this.#immutableSnapshot) {
      return this.#loadCurrentRoot();
    }

    const rootStats = await stat(this.rootDir);
    if (!rootStats.isDirectory()) {
      throw new TypeError('DAG source path must be a directory: ' + this.rootDir);
    }
    const files = await readBundleFiles(this.rootDir, this.#excludePaths);
    const bundleVersion = getBundleVersion(files);
    if (this.#latestSnapshot?.bundle?.bundleVersion === bundleVersion && this.#requestedFileReparses.size === 0) {
      return this.#latestSnapshot;
    }
    const bundle: DagBundleSnapshot = Object.freeze({
      bundleName: this.bundleName,
      bundleVersion,
      archive: (await gzipBuffer(Buffer.from(JSON.stringify(files)))).toString('base64'),
      ...(this.teamName === undefined ? {} : { teamName: this.teamName }),
    });
    const snapshotRoot = await materializeBundle(this.#bundleCacheDir, bundle);
    const parser = this.#bundleParser?.rootDir === snapshotRoot
      ? this.#bundleParser
      : new DagDirectorySource({ rootDir: snapshotRoot, onError: this.#onError }, true);
    const filesToReparse = new Set([...this.#requestedFileReparses].map((relativeFileloc) =>
      resolve(snapshotRoot, relativeFileloc),
    ));
    const parsed = await parser.#loadCurrentRoot(filesToReparse);
    const dags = parsed.dags.map((loaded) => Object.freeze({
      ...loaded,
      sourceFile: resolve(this.rootDir, relative(snapshotRoot, loaded.sourceFile)),
      bundleName: this.bundleName,
      bundleVersion,
    }));
    registerTaskSourceDescriptors(dags, this.rootDir, this.#bundleCacheDir, bundle);
    this.#bundleParser = parser;
    const snapshot: DagDirectorySnapshot = Object.freeze({
      sourceRoot: this.rootDir,
      filePaths: Object.freeze(parsed.filePaths.map((sourceFile) =>
        resolve(this.rootDir, relative(snapshotRoot, sourceFile)),
      ).sort((left, right) => left.localeCompare(right))),
      dags: Object.freeze(dags),
      importErrors: parsed.importErrors ?? Object.freeze([]),
      warnings: parsed.warnings ?? Object.freeze([]),
      bundle,
    });
    this.#requestedFileReparses.clear();
    this.#latestSnapshot = snapshot;
    return snapshot;
  }

  requestFileReparse(relativeFileloc: string): void {
    validateRelativeDagFileloc(relativeFileloc);
    this.#requestedFileReparses.add(relativeFileloc);
  }

  async loadVersion(bundle: DagBundleSnapshot, parsingContext: AirflowParsingContext = getParsingContext()): Promise<DagDirectorySnapshot> {
    const snapshotRoot = await this.materializeVersion(bundle);
    const parsed = await new DagDirectorySource({ rootDir: snapshotRoot, onError: this.#onError }, true)
      .#loadCurrentRoot(new Set(), parsingContext);
    const dags = parsed.dags.map((loaded) => Object.freeze({
      ...loaded,
      sourceFile: resolve(this.rootDir, relative(snapshotRoot, loaded.sourceFile)),
      bundleName: bundle.bundleName,
      bundleVersion: bundle.bundleVersion,
    }));
    registerTaskSourceDescriptors(dags, this.rootDir, this.#bundleCacheDir, bundle);
    return Object.freeze({
      sourceRoot: this.rootDir,
      filePaths: Object.freeze(parsed.filePaths.map((sourceFile) =>
        resolve(this.rootDir, relative(snapshotRoot, sourceFile)),
      ).sort((left, right) => left.localeCompare(right))),
      dags: Object.freeze(dags),
      importErrors: parsed.importErrors ?? Object.freeze([]),
      warnings: parsed.warnings ?? Object.freeze([]),
      bundle,
    });
  }

  async materializeVersion(bundle: DagBundleSnapshot): Promise<string> {
    if (bundle.bundleName !== this.bundleName) {
      throw new TypeError(`DAG bundle "${bundle.bundleName}" does not match source "${this.bundleName}".`);
    }
    const files = await decodeBundleArchive(bundle);
    if (getBundleVersion(files) !== bundle.bundleVersion) {
      throw new TypeError(`DAG bundle snapshot "${bundle.bundleVersion}" failed its content hash check.`);
    }
    return await materializeBundle(this.#bundleCacheDir, bundle, files);
  }

  async loadMaterializedVersion(
    bundleName: string,
    bundleVersion: string,
    parsingContext?: AirflowParsingContext,
  ): Promise<DagDirectorySnapshot> {
    if (bundleName !== this.bundleName || !/^[a-f0-9]{64}$/.test(bundleVersion)) {
      throw new TypeError('DAG bundle name or version is invalid for this source.');
    }
    const safeName = bundleName.replace(/[^A-Za-z0-9_.-]/g, '_');
    const snapshotRoot = resolve(this.#bundleCacheDir, safeName, bundleVersion);
    const files = await readBundleFiles(snapshotRoot, new Set(), true);
    if (getBundleVersion(files) !== bundleVersion) {
      throw new TypeError(`Materialized DAG bundle snapshot "${bundleVersion}" failed its content hash check.`);
    }
    const parsed = await new DagDirectorySource({ rootDir: snapshotRoot, onError: this.#onError }, true)
      .#loadCurrentRoot(new Set(), parsingContext);
    const dags = parsed.dags.map((loaded) => Object.freeze({
      ...loaded,
      sourceFile: resolve(this.rootDir, relative(snapshotRoot, loaded.sourceFile)),
      bundleName,
      bundleVersion,
    }));
    registerTaskSourceDescriptors(dags, this.rootDir, this.#bundleCacheDir, { bundleName, bundleVersion });
    return Object.freeze({
      sourceRoot: this.rootDir,
      filePaths: Object.freeze(parsed.filePaths.map((sourceFile) =>
        resolve(this.rootDir, relative(snapshotRoot, sourceFile)),
      ).sort((left, right) => left.localeCompare(right))),
      dags: Object.freeze(dags),
      importErrors: parsed.importErrors ?? Object.freeze([]),
      warnings: parsed.warnings ?? Object.freeze([]),
      bundle: null,
    });
  }

  async #loadCurrentRoot(
    forceReparseFiles: ReadonlySet<string> = new Set(),
    parsingContext: AirflowParsingContext = getParsingContext(),
  ): Promise<DagDirectorySnapshot> {
    const rootStats = await stat(this.rootDir);
    if (!rootStats.isDirectory()) {
      throw new TypeError('DAG source path must be a directory: ' + this.rootDir);
    }

    const yamlExtensions = getYamlDagsEnabled() ? getYamlDagExtensions() : new Set<string>();
    const filePaths = await findDagFiles(this.rootDir, yamlExtensions);
    const currentFiles = new Set(filePaths);
    const safeModeEnabled = getDagDiscoverySafeMode();
    const dags: LoadedDag[] = [];
    const dagOwners = new Map<string, string>();
    const dagPositions = new Map<string, number>();
    const duplicateFiles = new Map<string, Set<string>>();

    for (const sourceFile of filePaths) {
      let contents: Buffer;
      let fingerprint: string;
      try {
        contents = await readFile(sourceFile);
        fingerprint = createHash('sha256').update(contents).digest('hex');
      } catch (error) {
        this.#reportFileError(sourceFile, 'read-error', error);
        this.#appendCachedDags(sourceFile, dags, dagOwners, dagPositions, duplicateFiles);
        continue;
      }
      if (this.#reportedFileErrors.get(sourceFile) === 'read-error') {
        this.#reportedFileErrors.delete(sourceFile);
        this.#fileErrors.delete(sourceFile);
      }

      const yamlFile = isYamlDagFile(sourceFile, yamlExtensions);
      if (safeModeEnabled && !(yamlFile ? mightContainYamlDag(contents) : mightContainDag(contents))) {
        this.#fileCache.delete(sourceFile);
        this.#reportedFileErrors.delete(sourceFile);
        this.#fileErrors.delete(sourceFile);
        continue;
      }

      let entry = this.#fileCache.get(sourceFile);
      const forceReparse = forceReparseFiles.has(sourceFile);
      if (forceReparse || entry?.fingerprint !== fingerprint) {
        const checkLevel = getDagVersionInflationCheckLevel();
        const runtimeVaryingValueMessage = yamlFile
          ? null
          : getRuntimeVaryingValueMessage(contents.toString('utf8'), checkLevel);
        if (runtimeVaryingValueMessage !== null && checkLevel === 'error') {
          this.#fileCache.delete(sourceFile);
          this.#reportFileError(sourceFile, fingerprint, new Error(runtimeVaryingValueMessage));
          continue;
        }
        try {
          const parsedDags = yamlFile
            ? parseYamlDags(sourceFile, contents.toString('utf8'))
            : extractDags(await importDagModule(sourceFile, fingerprint, forceReparse, parsingContext));
          entry = Object.freeze({
            fingerprint,
            parsedAt: new Date(),
            dags: Object.freeze(parsedDags),
            sourceLanguage: yamlFile ? 'yaml' : /^(?:\.js|\.mjs|\.cjs)$/u.test(extname(sourceFile).toLowerCase())
              ? 'javascript' : 'typescript',
            runtimeVaryingValueMessage: checkLevel === 'warning' ? runtimeVaryingValueMessage : null,
          });
          this.#fileCache.set(sourceFile, entry);
          this.#reportedFileErrors.delete(sourceFile);
          this.#fileErrors.delete(sourceFile);
        } catch (error) {
          this.#reportFileError(sourceFile, fingerprint, error);
          entry = this.#fileCache.get(sourceFile);
        }
      }

      if (entry !== undefined) {
        this.#appendEntry(sourceFile, entry, dags, dagOwners, dagPositions, duplicateFiles);
      }
    }

    for (const cachedFile of this.#fileCache.keys()) {
      if (!currentFiles.has(cachedFile)) {
        this.#fileCache.delete(cachedFile);
      }
    }
    for (const sourceFile of this.#reportedFileErrors.keys()) {
      if (!currentFiles.has(sourceFile)) {
        this.#reportedFileErrors.delete(sourceFile);
        this.#fileErrors.delete(sourceFile);
      }
    }

    return Object.freeze({
      sourceRoot: this.rootDir,
      filePaths: Object.freeze(filePaths),
      dags: Object.freeze(dags),
      importErrors: Object.freeze([...this.#fileErrors.entries()]
        .map(([sourceFile, details]) => Object.freeze({
          relativeFileloc: relative(this.rootDir, sourceFile).split(sep).join('/'),
          message: details.message,
          stack: details.stack,
        }))
        .sort((left, right) => compareStrings(left.relativeFileloc, right.relativeFileloc))),
      warnings: Object.freeze([
        ...[...duplicateFiles]
          .sort(([left], [right]) => compareStrings(left, right))
          .map(([dagId, overwrittenFiles]) => {
            const winner = dagOwners.get(dagId);
            if (winner === undefined) {
              throw new Error(`Duplicate DAG warning for "${dagId}" has no active definition.`);
            }
            const fileloc = (sourceFile: string) => relative(this.rootDir, sourceFile).split(sep).join('/');
            const overwritten = [...overwrittenFiles].map(fileloc).sort(compareStrings);
            const activeFile = fileloc(winner);
            return Object.freeze({
              dagId,
              warningType: 'duplicate dag id' as const,
              message: `DAG ID ${JSON.stringify(dagId)} is defined in multiple files. ` +
                `The definition from ${JSON.stringify(activeFile)} was parsed last and is active; ` +
                `it replaces definitions from ${overwritten.map((path) => JSON.stringify(path)).join(', ')}.`,
            });
          }),
        ...dags.flatMap((loaded) => {
          const message = this.#fileCache.get(loaded.sourceFile)?.runtimeVaryingValueMessage;
          return message === null || message === undefined
            ? []
            : [Object.freeze({ dagId: loaded.dag.dagId, warningType: 'runtime varying value' as const, message })];
        }),
      ]),
      bundle: null,
    });
  }

  #appendCachedDags(
    sourceFile: string,
    dags: LoadedDag[],
    dagOwners: Map<string, string>,
    dagPositions: Map<string, number>,
    duplicateFiles: Map<string, Set<string>>,
  ): void {
    const entry = this.#fileCache.get(sourceFile);
    if (entry !== undefined) {
      this.#appendEntry(sourceFile, entry, dags, dagOwners, dagPositions, duplicateFiles);
    }
  }

  #appendEntry(
    sourceFile: string,
    entry: DagFileCacheEntry,
    dags: LoadedDag[],
    dagOwners: Map<string, string>,
    dagPositions: Map<string, number>,
    duplicateFiles: Map<string, Set<string>>,
  ): void {
    for (const dag of entry.dags) {
      const owner = dagOwners.get(dag.dagId);
      if (owner !== undefined) {
        if (owner !== sourceFile) {
          const overwritten = duplicateFiles.get(dag.dagId) ?? new Set<string>();
          overwritten.add(owner);
          duplicateFiles.set(dag.dagId, overwritten);
        }
        const position = dagPositions.get(dag.dagId);
        if (position === undefined) {
          throw new Error(`DAG ID "${dag.dagId}" has an owner but no loaded definition.`);
        }
        dagOwners.set(dag.dagId, sourceFile);
        dags[position] = Object.freeze({
          dag,
          sourceFile,
          sourceLanguage: entry.sourceLanguage,
          parsedAt: entry.parsedAt,
          bundleName: null,
          bundleVersion: null,
        });
        continue;
      }
      dagOwners.set(dag.dagId, sourceFile);
      dagPositions.set(dag.dagId, dags.length);
      dags.push(Object.freeze({
        dag,
        sourceFile,
        sourceLanguage: entry.sourceLanguage,
        parsedAt: entry.parsedAt,
        bundleName: null,
        bundleVersion: null,
      }));
    }
  }

  #reportFileError(sourceFile: string, fingerprint: string, error: unknown): void {
    if (this.#reportedFileErrors.get(sourceFile) === fingerprint) {
      return;
    }
    this.#reportedFileErrors.set(sourceFile, fingerprint);
    this.#fileErrors.set(sourceFile, serializeDagImportError(error));
    this.#onError(error, sourceFile);
  }
}

function serializeDagImportError(error: unknown): { readonly message: string; readonly stack: string | null } {
  return error instanceof Error
    ? Object.freeze({ message: error.message, stack: error.stack ?? null })
    : Object.freeze({ message: String(error), stack: null });
}

function registerTaskSourceDescriptors(
  dags: readonly LoadedDag[],
  sourceRoot: string,
  bundleCacheDir: string,
  bundle: Pick<DagBundleSnapshot, 'bundleName' | 'bundleVersion'>,
): void {
  for (const loaded of dags) {
    const descriptor: DagTaskSourceDescriptor = Object.freeze({
      dagId: loaded.dag.dagId,
      sourceRoot,
      bundleCacheDir,
      bundleName: bundle.bundleName,
      bundleVersion: bundle.bundleVersion,
    });
    dagSourceDescriptors.set(loaded.dag, descriptor);
    for (const task of loaded.dag.tasks) {
      taskSourceDescriptors.set(task, descriptor);
    }
  }
}

async function findDagFiles(rootDir: string, yamlExtensions: ReadonlySet<string>): Promise<string[]> {
  const pendingDirectories: { readonly path: string; readonly ignoreRules: readonly DagIgnoreRule[] }[] = [
    { path: rootDir, ignoreRules: Object.freeze([]) },
  ];
  const files: string[] = [];
  const syntax = getDagIgnoreFileSyntax();

  while (pendingDirectories.length > 0) {
    const current = pendingDirectories.pop();
    if (current === undefined) {
      continue;
    }
    const directory = current.path;
    const entries = await readdir(directory, { withFileTypes: true });
    entries.sort((left, right) => compareStrings(left.name, right.name));
    const ignoreFile = entries.find((entry) => entry.name === '.airflowignore' && entry.isFile());
    const localRules = ignoreFile === undefined
      ? []
      : parseDagIgnoreFile(
          resolve(directory, ignoreFile.name),
          await readFile(resolve(directory, ignoreFile.name), 'utf8'),
          syntax,
        );
    const ignoreRules = Object.freeze([...current.ignoreRules, ...localRules]);
    for (const entry of entries) {
      const entryPath = resolve(directory, entry.name);
      if (entry.isDirectory()) {
        if (entry.name !== 'node_modules' && !entry.name.startsWith('.')) {
          pendingDirectories.push({ path: entryPath, ignoreRules });
        }
      } else if (
        entry.isFile() &&
        (DAG_MODULE_EXTENSIONS.has(extname(entry.name).toLowerCase()) || isYamlDagFile(entry.name, yamlExtensions)) &&
        !isDagPathIgnored(entryPath, false, ignoreRules)
      ) {
        files.push(entryPath);
      }
    }
  }

  return files.sort((left, right) => left.localeCompare(right));
}

function mightContainDag(contents: Buffer): boolean {
  const source = contents.toString('utf8');
  return /dag/iu.test(source) && /airflow/iu.test(source);
}

interface DagIgnoreRule {
  readonly baseDir: string;
  readonly syntax: 'glob' | 'regexp';
  readonly pattern: string;
  readonly negated: boolean;
  readonly directoryOnly: boolean;
  readonly expression: RegExp | null;
}

function parseDagIgnoreFile(
  filename: string,
  contents: string,
  syntax: 'glob' | 'regexp',
): readonly DagIgnoreRule[] {
  const rules: DagIgnoreRule[] = [];
  for (const [index, rawLine] of contents.split(/\r?\n/u).entries()) {
    let pattern = rawLine.trim();
    if (pattern.length === 0 || pattern.startsWith('#')) {
      continue;
    }
    let negated = false;
    if (syntax === 'glob') {
      if (pattern.startsWith('\\#') || pattern.startsWith('\\!')) {
        pattern = pattern.slice(1);
      } else if (pattern.startsWith('!')) {
        negated = true;
        pattern = pattern.slice(1);
      }
    }
    if (pattern.length === 0) {
      continue;
    }
    const directoryOnly = syntax === 'glob' && pattern.endsWith('/');
    const normalizedPattern = syntax === 'glob'
      ? pattern.replace(/^\/+|\/+$/gu, '')
      : pattern;
    if (normalizedPattern.length === 0) {
      continue;
    }
    let expression: RegExp | null = null;
    if (syntax === 'regexp') {
      try {
        expression = new RegExp(normalizedPattern);
      } catch (error) {
        throw new TypeError(
          `Invalid regexp in .airflowignore at "${filename}" line ${index + 1}: ${normalizedPattern}`,
          { cause: error },
        );
      }
    }
    rules.push(Object.freeze({
      baseDir: resolve(filename, '..'),
      syntax,
      pattern: normalizedPattern,
      negated,
      directoryOnly,
      expression,
    }));
  }
  return Object.freeze(rules);
}

function isDagPathIgnored(
  candidatePath: string,
  isDirectory: boolean,
  rules: readonly DagIgnoreRule[],
): boolean {
  let ignored = false;
  for (const rule of rules) {
    if (!isWithinPath(rule.baseDir, candidatePath)) {
      continue;
    }
    const relativePath = relative(rule.baseDir, candidatePath).split(sep).join('/');
    const segments = relativePath.split('/').filter((segment) => segment.length > 0);
    for (let index = 0; index < segments.length; index += 1) {
      const relativeCandidate = segments.slice(0, index + 1).join('/');
      const candidateIsDirectory = index < segments.length - 1 || isDirectory;
      if (rule.directoryOnly && !candidateIsDirectory) {
        continue;
      }
      const segment = segments[index];
      if (segment === undefined) {
        continue;
      }
      const matches = rule.syntax === 'regexp'
        ? rule.expression?.test(segment) ?? false
        : matchesDagGlobPattern(relativeCandidate, rule.pattern);
      if (matches) {
        ignored = !rule.negated;
      }
    }
  }
  return ignored;
}

function matchesDagGlobPattern(relativePath: string, pattern: string): boolean {
  if (pattern.includes('/')) {
    return minimatch(relativePath, pattern, { dot: true, nonegate: true, nocomment: true });
  }
  return relativePath.split('/').some((segment) => minimatch(segment, pattern, { dot: true, nonegate: true, nocomment: true }));
}

interface BundleFile {
  readonly path: string;
  readonly contents: string;
}

async function readBundleFiles(
  rootDir: string,
  excludedPaths: ReadonlySet<string>,
  rejectSymlinks = false,
): Promise<readonly BundleFile[]> {
  const pendingDirectories = [rootDir];
  const paths: string[] = [];
  while (pendingDirectories.length > 0) {
    const directory = pendingDirectories.pop();
    if (directory === undefined) {
      continue;
    }
    const entries = await readdir(directory, { withFileTypes: true });
    entries.sort((left, right) => compareStrings(left.name, right.name));
    for (const entry of entries) {
      if (rejectSymlinks && entry.isSymbolicLink()) {
        throw new TypeError('Materialized DAG bundles must not contain symbolic links.');
      }
      if (entry.isDirectory()) {
        const path = resolve(directory, entry.name);
        if (
          !['.git', 'node_modules', '.airflow-ts', '.aws', '.ssh', '.gnupg', '.venv', '.cache', 'coverage'].includes(entry.name) &&
          !isExcludedPath(path, excludedPaths)
        ) {
          pendingDirectories.push(path);
        }
      } else if (entry.isFile()) {
        const path = resolve(directory, entry.name);
        if (!isExcludedPath(path, excludedPaths) && !isSensitiveBundleFile(basename(path))) {
          paths.push(path);
        }
      }
    }
  }
  paths.sort((left, right) => compareStrings(relative(rootDir, left), relative(rootDir, right)));
  return Object.freeze(await Promise.all(paths.map(async (path) => Object.freeze({
    path: relative(rootDir, path).split(sep).join('/'),
    contents: (await readFile(path)).toString('base64'),
  }))));
}

function isSensitiveBundleFile(name: string): boolean {
  const normalized = name.toLowerCase();
  return normalized === '.env' ||
    normalized.startsWith('.env.') ||
    ['.netrc', '.npmrc', '.pypirc'].includes(normalized) ||
    /\.(?:db|sqlite3?)(?:-(?:wal|shm))?$/.test(normalized) ||
    /\.(?:pem|key|p12|pfx|crt)$/.test(normalized);
}

function isExcludedPath(candidate: string, exclusions: ReadonlySet<string>): boolean {
  for (const excludedPath of exclusions) {
    if (isWithinPath(excludedPath, candidate)) {
      return true;
    }
  }
  return false;
}

function isWithinPath(parent: string, candidate: string): boolean {
  const pathFromParent = relative(parent, candidate);
  return pathFromParent === '' ||
    (pathFromParent !== '..' && !pathFromParent.startsWith(`..${sep}`) && !isAbsolute(pathFromParent));
}

function getBundleVersion(files: readonly BundleFile[]): string {
  const hash = createHash('sha256');
  for (const file of files) {
    const path = Buffer.from(file.path, 'utf8');
    const contents = Buffer.from(file.contents, 'base64');
    const pathLength = Buffer.allocUnsafe(4);
    pathLength.writeUInt32BE(path.byteLength);
    const contentsLength = Buffer.allocUnsafe(8);
    contentsLength.writeBigUInt64BE(BigInt(contents.byteLength));
    hash.update(pathLength);
    hash.update(path);
    hash.update(contentsLength);
    hash.update(contents);
  }
  return hash.digest('hex');
}

function compareStrings(left: string, right: string): number {
  return left < right ? -1 : left > right ? 1 : 0;
}

async function decodeBundleArchive(bundle: DagBundleSnapshot): Promise<readonly BundleFile[]> {
  if (typeof bundle.archive !== 'string' || typeof bundle.bundleVersion !== 'string' || !/^[a-f0-9]{64}$/.test(bundle.bundleVersion)) {
    throw new TypeError('DAG bundle snapshot is malformed.');
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse((await gunzipBuffer(Buffer.from(bundle.archive, 'base64'))).toString('utf8')) as unknown;
  } catch (error) {
    throw new TypeError('DAG bundle snapshot archive is invalid.', { cause: error });
  }
  if (!Array.isArray(parsed)) {
    throw new TypeError('DAG bundle snapshot archive must contain a file list.');
  }
  const files = parsed.map((value): BundleFile => {
    const record = typeof value === 'object' && value !== null
      ? value as Record<string, unknown>
      : null;
    if (
      record === null ||
      typeof record.path !== 'string' ||
      typeof record.contents !== 'string'
    ) {
      throw new TypeError('DAG bundle snapshot contains an invalid file record.');
    }
    return Object.freeze({
      path: record.path,
      contents: record.contents,
    });
  });
  for (let index = 0; index < files.length; index += 1) {
    const file = files[index];
    const previous = files[index - 1];
    if (
      file === undefined ||
      (previous !== undefined && compareStrings(previous.path, file.path) >= 0) ||
      Buffer.from(file.contents, 'base64').toString('base64') !== file.contents
    ) {
      throw new TypeError('DAG bundle snapshot file list is not canonical.');
    }
  }
  return Object.freeze(files);
}

export async function readDagBundleArchiveFiles(
  bundle: DagBundleSnapshot,
): Promise<readonly { readonly relativeFileloc: string; readonly content: string }[]> {
  const files = await decodeBundleArchive(bundle);
  if (getBundleVersion(files) !== bundle.bundleVersion) {
    throw new TypeError(`DAG bundle snapshot "${bundle.bundleVersion}" failed its content hash check.`);
  }
  return Object.freeze(files.map((file) => Object.freeze({
    relativeFileloc: file.path,
    content: Buffer.from(file.contents, 'base64').toString('utf8'),
  })));
}

async function materializeBundle(
  bundleCacheDir: string,
  bundle: DagBundleSnapshot,
  providedFiles?: readonly BundleFile[],
): Promise<string> {
  const files = providedFiles ?? await decodeBundleArchive(bundle);
  const safeName = bundle.bundleName.replace(/[^A-Za-z0-9_.-]/g, '_');
  if (safeName.length === 0 || safeName === '.' || safeName === '..' || !/^[a-f0-9]{64}$/.test(bundle.bundleVersion)) {
    throw new TypeError('DAG bundle name or version is invalid.');
  }
  const bundleRoot = resolve(bundleCacheDir);
  const targetRoot = resolve(bundleRoot, safeName, bundle.bundleVersion);
  const targetStats = await lstat(targetRoot).catch((error: unknown) => {
    if (typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT') {
      return null;
    }
    throw error;
  });
  if (targetStats !== null) {
    if (targetStats.isDirectory()) {
      const materializedFiles = await readBundleFiles(targetRoot, new Set(), true);
      if (getBundleVersion(materializedFiles) === bundle.bundleVersion) {
        return targetRoot;
      }
      await removeBundleDirectory(targetRoot);
    } else {
      if (!targetStats.isSymbolicLink()) {
        await chmod(targetRoot, 0o644);
      }
      await rm(targetRoot, { force: true });
    }
  }

  const stagingRoot = resolve(bundleRoot, safeName, `${bundle.bundleVersion}.tmp-${randomUUID()}`);
  await mkdir(stagingRoot, { recursive: true });
  try {
    for (const file of files) {
      if (
        file.path.length === 0 ||
        file.path.includes('\\') ||
        file.path.startsWith('/') ||
        file.path.split('/').some((segment) => segment === '' || segment === '.' || segment === '..' ||
          ['.git', 'node_modules', '.airflow-ts', '.aws', '.ssh', '.gnupg', '.venv', '.cache', 'coverage'].includes(segment)) ||
        isSensitiveBundleFile(basename(file.path))
      ) {
        throw new TypeError('DAG bundle snapshot contains an invalid relative path.');
      }
      const targetPath = resolve(stagingRoot, file.path);
      const relativeTarget = relative(stagingRoot, targetPath);
      if (relativeTarget.startsWith('..') || relativeTarget === '' || relativeTarget.includes(`..${sep}`)) {
        throw new TypeError('DAG bundle snapshot path escapes its root.');
      }
      await mkdir(resolve(targetPath, '..'), { recursive: true });
      await writeFile(targetPath, Buffer.from(file.contents, 'base64'));
      await chmod(targetPath, 0o444);
    }
    await makeBundleDirectoriesReadOnly(stagingRoot);
    await mkdir(resolve(targetRoot, '..'), { recursive: true });
    try {
      await rename(stagingRoot, targetRoot);
    } catch (error) {
      try {
        if ((await stat(targetRoot)).isDirectory()) {
          await removeBundleDirectory(stagingRoot);
          return targetRoot;
        }
      } catch {
        throw error;
      }
      throw error;
    }
    return targetRoot;
  } catch (error) {
    await removeBundleDirectory(stagingRoot);
    throw error;
  }
}

function gzipBuffer(contents: Buffer): Promise<Buffer> {
  return new Promise((resolveBuffer, reject) => {
    gzip(contents, (error, compressed) => {
      if (error !== null) {
        reject(error);
      } else {
        resolveBuffer(compressed);
      }
    });
  });
}

function gunzipBuffer(contents: Buffer): Promise<Buffer> {
  return new Promise((resolveBuffer, reject) => {
    gunzip(contents, (error, decompressed) => {
      if (error !== null) {
        reject(error);
      } else {
        resolveBuffer(decompressed);
      }
    });
  });
}

async function removeBundleDirectory(rootDir: string): Promise<void> {
  const directories: string[] = [];
  const pendingDirectories = [rootDir];
  while (pendingDirectories.length > 0) {
    const directory = pendingDirectories.pop();
    if (directory === undefined) {
      continue;
    }
    directories.push(directory);
    const entries = await readdir(directory, { withFileTypes: true }).catch((error: unknown) => {
      if (typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT') {
        return [];
      }
      throw error;
    });
    for (const entry of entries) {
      const path = resolve(directory, entry.name);
      if (entry.isDirectory()) {
        pendingDirectories.push(path);
      } else if (entry.isFile()) {
        await chmod(path, 0o644);
      }
    }
  }
  for (const directory of directories.reverse()) {
    await chmod(directory, 0o755).catch((error: unknown) => {
      if (!(typeof error === 'object' && error !== null && 'code' in error && error.code === 'ENOENT')) {
        throw error;
      }
    });
  }
  await rm(rootDir, { recursive: true, force: true });
}

async function makeBundleDirectoriesReadOnly(rootDir: string): Promise<void> {
  const pendingDirectories = [rootDir];
  const directories: string[] = [];
  while (pendingDirectories.length > 0) {
    const directory = pendingDirectories.pop();
    if (directory === undefined) {
      continue;
    }
    directories.push(directory);
    const entries = await readdir(directory, { withFileTypes: true });
    for (const entry of entries) {
      if (entry.isDirectory()) {
        pendingDirectories.push(resolve(directory, entry.name));
      }
    }
  }
  for (const directory of directories.reverse()) {
    await chmod(directory, 0o555);
  }
}

export async function importDagModule(
  sourceFile: string,
  fingerprint?: string,
  forceReload = false,
  parsingContext: AirflowParsingContext = getParsingContext(),
): Promise<unknown> {
  return await runWithParsingContext(parsingContext, async () => {
    const extension = extname(sourceFile).toLowerCase();
    if (extension === '.cjs') {
      const resolvedPath = requireFromHere.resolve(sourceFile);
      delete requireFromHere.cache[resolvedPath];
      return requireFromHere(sourceFile) as unknown;
    }

    if (extension === '.ts' || extension === '.tsx' || extension === '.mts' || extension === '.cts') {
      await registerTsxEsmLoader();
    }
    if (extension === '.cts') {
      const resolvedPath = requireFromHere.resolve(sourceFile);
      delete requireFromHere.cache[resolvedPath];
    }
    const moduleUrl = pathToFileURL(sourceFile);
    if (fingerprint !== undefined) {
      moduleUrl.searchParams.set('dag-source-version',
        forceReload ? `${fingerprint}-${randomUUID()}` : fingerprint);
    }
    if (parsingContext.dagId !== null || parsingContext.taskId !== null) {
      const parsingContextHash = createHash('sha256')
        .update(JSON.stringify([parsingContext.dagId, parsingContext.taskId]))
        .digest('hex');
      moduleUrl.searchParams.set('dag-parsing-context', parsingContextHash);
    }
    return import(moduleUrl.href) as Promise<unknown>;
  });
}

async function registerTsxEsmLoader(): Promise<void> {
  tsxEsmLoaderRegistration ??= import('tsx/esm/api').then(({ register }) => {
    register();
  });
  await tsxEsmLoaderRegistration;
}

function validateRelativeDagFileloc(relativeFileloc: string): void {
  if (
    typeof relativeFileloc !== 'string' || relativeFileloc.length === 0 || relativeFileloc.length > 2_000 ||
    relativeFileloc.startsWith('/') || relativeFileloc.includes('\\') ||
    relativeFileloc.split('/').some((segment) => segment.length === 0 || segment === '.' || segment === '..')
  ) {
    throw new TypeError('DAG file location must be a safe bundle-relative path.');
  }
}

function extractDags(loadedModule: unknown): DAG[] {
  if (loadedModule instanceof DAG) return [loadedModule];
  if (typeof loadedModule !== 'object' || loadedModule === null) {
    return [];
  }
  const exports = loadedModule as Record<string, unknown>;
  const candidates = Object.values(exports);
  const defaultExport = exports.default;
  if (typeof defaultExport === 'object' && defaultExport !== null && !(defaultExport instanceof DAG)) {
    candidates.push(...Object.values(defaultExport as Record<string, unknown>));
  }
  return [...new Set(candidates.filter((value): value is DAG => value instanceof DAG))];
}

function reportDagFileError(error: unknown, sourceFile: string): void {
  const message = error instanceof Error ? error.message : String(error);
  console.error('DAG file error (' + sourceFile + '): ' + message);
}
