/**
 * Runs a metadata server and N storage nodes, each as its own OS process, so
 * you can kill one with `kill -9 <pid>` and watch the cluster heal.
 *
 *   npm run cluster                     # 4 storage nodes across 2 zones on this machine
 *   npm run cluster -- --nodes 6 --zones 3
 *
 * Environment: PORT (metadata server, default 4000), HOST (default 127.0.0.1;
 * use 0.0.0.0 to accept other devices or in a container), DATA_ROOT (default
 * ./data), DFS_SECRET (default: generated once and kept in DATA_ROOT/secret.key).
 * Storage nodes always bind to 127.0.0.1: everything outside reaches them
 * through the metadata server's gateway.
 */
import { spawn } from 'node:child_process';
import type { ChildProcess } from 'node:child_process';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { randomBytes } from 'node:crypto';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = fileURLToPath(new URL('..', import.meta.url));
const arg = (name: string, fallback: number) => {
  const i = process.argv.indexOf(name);
  return i === -1 ? fallback : Number(process.argv[i + 1]);
};
const count = arg('--nodes', Number(process.env.NODES ?? 4));
const zones = arg('--zones', Number(process.env.ZONES ?? 2));
const masterPort = Number(process.env.PORT ?? 4000);
const dataRoot = resolve(root, process.env.DATA_ROOT ?? 'data');
const masterUrl = `http://127.0.0.1:${masterPort}`;

async function clusterSecret(): Promise<string> {
  if (process.env.DFS_SECRET) return process.env.DFS_SECRET;
  const file = join(dataRoot, 'secret.key');
  try {
    return (await readFile(file, 'utf8')).trim();
  } catch {
    await mkdir(dataRoot, { recursive: true });
    const secret = randomBytes(32).toString('base64url');
    await writeFile(file, secret + '\n', { mode: 0o600 });
    return secret;
  }
}
const secret = await clusterSecret();

const children: ChildProcess[] = [];
function run(script: string, env: Record<string, string>): ChildProcess {
  const child = spawn(process.execPath, [script], {
    cwd: root,
    env: { ...process.env, ...env, DFS_SECRET: secret },
    stdio: 'inherit',
  });
  children.push(child);
  return child;
}

run('src/master/main.ts', { PORT: String(masterPort), HOST: process.env.HOST ?? '127.0.0.1', DATA_DIR: join(dataRoot, 'master') });
await new Promise((r) => setTimeout(r, 500));

const zoneNames = ['zone-a', 'zone-b', 'zone-c', 'zone-d', 'zone-e'];
for (let i = 1; i <= count; i++) {
  const child = run('src/node/main.ts', {
    NODE_ID: `node-${i}`,
    PORT: String(masterPort + 1000 + i),
    HOST: '127.0.0.1',
    ZONE: zoneNames[(i - 1) % Math.max(1, Math.min(zones, zoneNames.length))]!,
    DATA_DIR: join(dataRoot, `node-${i}`),
    MASTER_URL: masterUrl,
  });
  console.log(`started node-${i} (pid ${child.pid})`);
}

setTimeout(() => {
  console.log(`\n  Web UI:  http://localhost:${masterPort}   (the first account you create becomes the admin)`);
  console.log('  CLI:     npm run dfs -- help');
  console.log('  Crash a node: kill -9 <pid> (pids above), or use "Simulate crash" in the Cluster tab\n');
}, 900);

function shutdown() {
  for (const c of children) c.kill('SIGTERM');
  setTimeout(() => process.exit(0), 400);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
for (const c of children) {
  c.on('exit', (code, signal) => {
    if (c === children[0] && code !== 0 && signal === null) {
      console.error('metadata server exited unexpectedly; stopping the cluster');
      shutdown();
    }
  });
}
