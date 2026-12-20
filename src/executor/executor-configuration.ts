import { validateTeamName } from '../team-ownership.js';

export interface ExecutorBinding {
  readonly name: string;
  readonly type: string;
  readonly team: string | null;
}

export class ExecutorConfiguration {
  readonly bindings: readonly ExecutorBinding[];
  readonly teams: readonly string[];
  readonly defaultName: string;
  readonly configured: boolean;
  readonly #groups = new Map<string | null, readonly ExecutorBinding[]>();

  constructor(value: string | undefined, fallback = 'LocalExecutor', multiTeam = false) {
    this.configured = value !== undefined && value.trim() !== '';
    if (!this.configured) {
      if (fallback.trim().length === 0 || fallback.length > 250) {
        throw new TypeError('Default executor name must be from 1 through 250 characters.');
      }
      const binding = Object.freeze({ name: fallback, type: fallback, team: null });
      this.#groups.set(null, Object.freeze([binding]));
      this.bindings = Object.freeze([binding]);
      this.teams = Object.freeze([]);
      this.defaultName = fallback;
      return;
    }
    const groups = value!.split(';');
    const bindings: ExecutorBinding[] = [];
    for (const [index, group] of groups.entries()) {
      const parts = group.split('=');
      if (parts.length > 2 || (index === 0 && parts.length !== 1) || (index > 0 && parts.length !== 2)) {
        throw new TypeError('Executor configuration must start with global executors, followed by team assignments.');
      }
      const team = parts.length === 2 ? parts[0]!.trim() : null;
      if (team !== null) {
        if (!multiTeam) throw new TypeError('Team executor configuration requires core.multi_team.');
        validateTeamName(team);
      }
      if (this.#groups.has(team)) throw new TypeError(`Executor configuration repeats team "${team}".`);
      const entries: ExecutorBinding[] = [];
      const names = new Set<string>();
      for (const entry of parts.at(-1)!.split(',')) {
        const alias = entry.trim().split(':');
        if (alias.length > 2) throw new TypeError('Executor entries must use name or alias:name.');
        const type = alias.at(-1)!.trim();
        const localName = alias.length === 2 ? alias[0]!.trim() : type;
        if (![type, localName].every((name) => /^[A-Za-z_][A-Za-z0-9_.-]*$/.test(name))) {
          throw new TypeError('Executor names and aliases must be valid identifiers.');
        }
        if (names.has(type) || names.has(localName)) {
          throw new TypeError(`Executor configuration repeats "${localName}" in ${team ?? 'the global scope'}.`);
        }
        names.add(type);
        names.add(localName);
        const name = team === null ? localName : `${team}::${localName}`;
        if (name.length > 250 || type.length > 250) throw new TypeError('Executor names can contain at most 250 characters.');
        entries.push(Object.freeze({ name, type, team }));
      }
      this.#groups.set(team, Object.freeze(entries));
      bindings.push(...entries);
    }
    this.bindings = Object.freeze(bindings);
    this.teams = Object.freeze([...this.#groups.keys()].filter((team): team is string => team !== null));
    this.defaultName = this.#groups.get(null)![0]!.name;
  }

  resolve(team: string | null, requested: string | null = null): string {
    if (!this.configured) return requested ?? this.defaultName;
    const global = this.#groups.get(null)!;
    const scoped = team === null ? undefined : this.#groups.get(team);
    if (requested === null) return (scoped ?? global)[0]!.name;
    for (const binding of [...(scoped ?? []), ...global]) {
      const localName = binding.team === null ? binding.name : binding.name.slice(binding.team.length + 2);
      if (requested === binding.name || requested === localName || requested === binding.type) return binding.name;
    }
    throw new TypeError(`Executor "${requested}" is not configured for ${team ?? 'the global scope'}.`);
  }
}
