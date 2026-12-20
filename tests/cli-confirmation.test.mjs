import assert from 'node:assert/strict';
import { stdin, stderr } from 'node:process';
import test from 'node:test';
import { confirmAction } from '../dist/cli-common.js';

test('CLI confirmation handles explicit approval, interactive answers and cancellation', async (t) => {
  const descriptors = [stdin, stderr].map((stream) => Object.getOwnPropertyDescriptor(stream, 'isTTY'));
  const setTty = (value) => {
    for (const stream of [stdin, stderr]) Object.defineProperty(stream, 'isTTY', { value, configurable: true });
  };
  const writes = [];
  t.mock.method(stderr, 'write', (value) => { writes.push(String(value)); return true; });
  try {
    setTty(false);
    await confirmAction('Clear?', true);
    await assert.rejects(confirmAction('Clear?', false), /--yes/);
    setTty(true);
    for (const answer of ['yes', 'Y', 'no', '']) {
      const confirmation = confirmAction('Clear?', false);
      stdin.emit('data', Buffer.from(answer + '\n'));
      if (answer === 'yes' || answer === 'Y') await confirmation;
      else await assert.rejects(confirmation, /cancelled/);
    }
    assert.ok(writes.some((value) => value.includes('Clear? [y/N]')));
  } finally {
    [stdin, stderr].forEach((stream, index) => {
      if (descriptors[index] === undefined) delete stream.isTTY;
      else Object.defineProperty(stream, 'isTTY', descriptors[index]);
    });
  }
});
