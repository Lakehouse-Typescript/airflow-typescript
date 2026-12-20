import { hostname, userInfo } from 'node:os';
import type { TaskExecutionMetadata } from '../context.js';

export function currentTaskExecutionMetadata(pid = process.pid): TaskExecutionMetadata {
  let unixname: string | null;
  try {
    unixname = userInfo().username || null;
  } catch {
    unixname = process.env.USER ?? process.env.USERNAME ?? null;
  }
  return Object.freeze({ hostname: hostname(), unixname, pid });
}
