import { spawn } from 'node:child_process';
import { writeFile } from 'node:fs/promises';
import { extname } from 'node:path';

export async function saveDagGraph(dot: string, filename: string): Promise<void> {
  const format = extname(filename).slice(1).toLowerCase();
  if (format === 'dot') {
    await writeFile(filename, dot, 'utf8');
    return;
  }
  if (!['svg', 'png', 'pdf'].includes(format)) {
    throw new Error('--save must have a .dot, .svg, .png, or .pdf extension.');
  }
  const content = await new Promise<Buffer>((resolve, reject) => {
    const child = spawn('dot', ['-T' + format], { stdio: ['pipe', 'pipe', 'pipe'] });
    const chunks: Buffer[] = [];
    const errors: Buffer[] = [];
    let size = 0;
    let errorSize = 0;
    const timeout = setTimeout(() => {
      child.kill();
      reject(new Error('Graphviz exceeded its rendering timeout.'));
    }, 30000);
    child.on('error', (error: NodeJS.ErrnoException) => {
      clearTimeout(timeout);
      reject(error.code === 'ENOENT' ? new Error('Install Graphviz to render this format.') : error);
    });
    child.stdout.on('data', (chunk: Buffer) => {
      size += chunk.length;
      if (size > 32 * 1024 * 1024) {
        child.kill();
        clearTimeout(timeout);
        reject(new Error('Graphviz output exceeded 32 MiB.'));
      } else chunks.push(chunk);
    });
    child.stderr.on('data', (chunk: Buffer) => {
      if (errorSize < 65536) errors.push(chunk);
      errorSize += chunk.length;
    });
    child.stdin.on('error', () => {});
    child.on('close', (code) => {
      clearTimeout(timeout);
      if (code === 0) resolve(Buffer.concat(chunks));
      else reject(new Error('Graphviz could not render the DAG' +
        (errors.length === 0 ? '.' : ': ' + Buffer.concat(errors).toString('utf8').trim())));
    });
    child.stdin.end(dot);
  });
  await writeFile(filename, content);
}
