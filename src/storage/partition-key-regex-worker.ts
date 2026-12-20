import { parentPort, workerData } from 'node:worker_threads';

if (parentPort === null || typeof workerData !== 'string') {
  throw new TypeError('A partition-key regular expression is required.');
}

const expression = new RegExp(workerData);
parentPort.on('message', (keys: readonly (string | null)[]) => {
  const matches: number[] = [];
  for (let index = 0; index < keys.length; index++) {
    const key = keys[index];
    if (key !== null && key !== undefined && expression.test(key)) matches.push(index);
  }
  parentPort!.postMessage(matches);
});
