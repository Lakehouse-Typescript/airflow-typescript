export function validateTeamName(name: string): void {
  if (typeof name !== 'string' || !/^[a-z0-9_-]{3,50}$/.test(name) || name.includes('__')) {
    throw new TypeError('Team names must contain 3–50 lowercase letters, digits, hyphens, or single underscores.');
  }
}

export function defaultTeamPoolName(name: string): string {
  validateTeamName(name);
  return 'default_pool_' + name;
}

export function isDefaultTaskPool(task: { readonly pool: string; readonly poolIsDefault?: boolean }): boolean {
  return task.poolIsDefault ?? (task.pool === 'default_pool');
}
