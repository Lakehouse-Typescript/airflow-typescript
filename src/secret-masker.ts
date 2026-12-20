import { getMinLengthMaskedSecret } from './config.js';
import { collectTemplateSecrets, sensitiveNameMatcher } from './rendered-fields.js';
import type { ConnectionResult } from './types.js';

export class TaskSecretMasker {
  readonly #secrets = new Set<string>();

  add(value: unknown, name?: string): void {
    if (name !== undefined && !sensitiveNameMatcher()(name)) return;
    const minimum = getMinLengthMaskedSecret();
    const pending = [value];
    const seen = new WeakSet<object>();
    while (pending.length > 0) {
      const item = pending.pop();
      if (typeof item === 'string' || typeof item === 'number' || typeof item === 'boolean') {
        const secret = String(item);
        if (secret.length === 0 || secret.length < minimum) continue;
        this.#secrets.add(secret);
        try {
          const encoded = encodeURIComponent(secret);
          this.#secrets.add(encoded);
          this.#secrets.add(encoded.replaceAll('%20', '+'));
        } catch { /* Unpaired surrogates cannot be URI encoded. */ }
      } else if (typeof item === 'object' && item !== null && !seen.has(item)) {
        seen.add(item);
        for (const child of Object.values(item)) pending.push(child);
      }
    }
  }

  registerVariable(key: string, value: string): void {
    for (const secret of collectTemplateSecrets([[key, value]], [])) this.add(secret);
  }

  registerConnection(connection: ConnectionResult): void {
    for (const secret of collectTemplateSecrets([], [connection as unknown as Record<string, unknown>])) this.add(secret);
  }

  mask(text: string): string {
    for (const secret of [...this.#secrets].sort((a, b) => b.length - a.length)) {
      text = text.replaceAll(secret, '***');
    }
    return text;
  }

  get active(): boolean { return this.#secrets.size > 0; }

  values(): readonly string[] { return [...this.#secrets]; }
}
