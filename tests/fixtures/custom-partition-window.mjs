import { Window, WindowDirection } from '../../dist/index.js';

export class SelectedKeysWindow extends Window {
  windowType = 'example.selected-keys.v1';
  expectedDecodedType = 'string';

  constructor(keys, direction = WindowDirection.FORWARD) {
    super('custom', direction);
    if (!Array.isArray(keys) || keys.length === 0 || keys.some((key) => typeof key !== 'string' || !key.length)) {
      throw new TypeError('Keys must be non-empty strings.');
    }
    this.keys = [...keys];
  }

  serialize() {
    return { keys: this.keys };
  }

  toUpstream() {
    return this.direction === WindowDirection.BACKWARD ? [...this.keys].reverse() : [...this.keys];
  }
}

export const partitionWindowFactories = {
  'example.selected-keys.v1': ({ keys }, direction) => new SelectedKeysWindow(keys, direction),
};
