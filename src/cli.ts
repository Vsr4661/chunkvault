#!/usr/bin/env node
import { createReadStream, createWriteStream } from 'node:fs';
import { chmod, mkdir, readFile, stat, writeFile } from 'node:fs/promises';
import { homedir } from 'node:os';
import { basename, dirname, join } from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createInterface } from 'node:readline';
import { DfsClient } from './client/client.ts';
import { formatBytes } from './shared/util.ts';
import type { FileMeta } from './shared/types.ts';

const USAGE = `ChunkVault CLI

Usage: npm run dfs -- <command> [args]

Account
  register <username>              Create an account (prompts for a password)
  login <username>                 Sign in; the session is saved in ~/.config/chunkvault
  logout                           Forget the saved session
  whoami                           Show the signed-in user and storage used

Files
  upload <path> [--name <name>]    Upload a file
  download <id|name> [output]      Download a file (default: its own name)
  ls                               List files and their replication health
  rm <id|name>                     Delete a file
  share <id|name> [--hours <n>]    Create a public link (no expiry unless --hours)

Cluster
  status                           Nodes, zones, capacity and recent events

Options
  --master <url>   Metadata server (default $DFS_MASTER or http://127.0.0.1:4000)
  --gateway        Send file bytes through the metadata server instead of talking to
                   storage nodes directly (needed when the nodes are not reachable from
                   this machine, e.g. in Docker or a deployed single-container cluster)`;

const args = process.argv.slice(2);
function takeFlag(name: string, hasValue: boolean): string | boolean | undefined {
  const i = args.indexOf(name);
  if (i === -1) return undefined;
  const value = hasValue ? args[i + 1] : true;
  args.splice(i, hasValue ? 2 : 1);
  return value;
}

const masterUrl = ((takeFlag('--master', true) as string | undefined) ?? process.env.DFS_MASTER ?? 'http://127.0.0.1:4000').replace(/\/$/, '');
const viaGateway = Boolean(takeFlag('--gateway', false));
const nameFlag = takeFlag('--name', true) as string | undefined;
const hoursFlag = takeFlag('--hours', true) as string | undefined;
const [command, ...rest] = args;

// ------------------------------------------------------------ saved sessions
const credentialsPath = join(process.env.XDG_CONFIG_HOME ?? join(homedir(), '.config'), 'chunkvault', 'credentials.json');

async function loadCredentials(): Promise<Record<string, { token: string; username: string }>> {
  try {
    return JSON.parse(await readFile(credentialsPath, 'utf8'));
  } catch {
    return {};
  }
}

async function saveCredentials(all: Record<string, { token: string; username: string }>): Promise<void> {
  await mkdir(dirname(credentialsPath), { recursive: true });
  await writeFile(credentialsPath, JSON.stringify(all, null, 2), { mode: 0o600 });
  await chmod(credentialsPath, 0o600);
}

const saved = (await loadCredentials())[masterUrl];
const client = new DfsClient(masterUrl, { token: process.env.DFS_TOKEN ?? saved?.token });

function promptPassword(question: string): Promise<string> {
  if (process.env.DFS_PASSWORD) return Promise.resolve(process.env.DFS_PASSWORD);
  return new Promise((resolve) => {
    const rl = createInterface({ input: process.stdin, output: process.stdout, terminal: true });
    const output = rl as unknown as { _writeToOutput: (s: string) => void };
    let muted = false;
    output._writeToOutput = (s: string) => {
      if (!muted || s.includes(question)) process.stdout.write(s);
    };
    rl.question(question, (answer) => {
      rl.close();
      process.stdout.write('\n');
      resolve(answer);
    });
    muted = true;
  });
}

async function signIn(kind: 'login' | 'register', username: string | undefined): Promise<void> {
  if (!username) throw new Error(`${kind} needs a username`);
  const password = await promptPassword('Password: ');
  const reply = kind === 'login' ? await client.login(username, password) : await client.register(username, password);
  const all = await loadCredentials();
  all[masterUrl] = { token: reply.token, username: reply.user.username };
  await saveCredentials(all);
  console.log(`Signed in to ${masterUrl} as ${reply.user.username}${reply.user.role === 'admin' ? ' (admin)' : ''}.`);
}

// --------------------------------------------------------------------- files
function progress(total: number) {
  const start = Date.now();
  return (done: number) => {
    if (!process.stderr.isTTY) return;
    const pct = total ? Math.round((done / total) * 100) : 100;
    const bar = '#'.repeat(Math.round(pct / 4)).padEnd(25, '.');
    const rate = done / Math.max((Date.now() - start) / 1000, 0.001);
    process.stderr.write(`\r  [${bar}] ${pct}%  ${formatBytes(done)} / ${formatBytes(total)}  ${formatBytes(rate)}/s   `);
    if (done >= total) process.stderr.write('\n');
  };
}

const authHeader = (): Record<string, string> => (client.token ? { authorization: `Bearer ${client.token}` } : {});

async function upload(path: string): Promise<void> {
  const { size } = await stat(path);
  const name = nameFlag ?? basename(path);
  let meta: FileMeta & { uploadedChunks?: number; dedupedChunks?: number };
  if (viaGateway) {
    const res = await fetch(`${masterUrl}/api/upload?name=${encodeURIComponent(name)}`, {
      method: 'POST',
      body: Readable.toWeb(createReadStream(path)) as ReadableStream,
      headers: { ...authHeader(), 'content-length': String(size) },
      duplex: 'half',
    } as RequestInit);
    if (!res.ok) throw new Error(`upload failed: ${res.status} ${await res.text()}`);
    meta = (await res.json()) as typeof meta;
  } else {
    meta = await client.upload(name, createReadStream(path), progress(size));
  }
  console.log(`Uploaded "${meta.name}" (${formatBytes(meta.size)}, ${meta.chunks.length} chunk${meta.chunks.length === 1 ? "" : "s"})`);
  if (meta.dedupedChunks) console.log(`  ${meta.dedupedChunks} chunk(s) were already stored and were not sent again`);
  console.log(`  id: ${meta.id}`);
}

async function download(target: string, output?: string): Promise<void> {
  const file = await client.resolve(target);
  const out = output ?? file.name;
  if (viaGateway) {
    const res = await fetch(`${masterUrl}/api/download/${file.id}`, { headers: authHeader() });
    if (!res.ok || !res.body) throw new Error(`download failed: ${res.status} ${await res.text()}`);
    await pipeline(Readable.fromWeb(res.body as never), createWriteStream(out));
  } else {
    const report = progress(file.size);
    let done = 0;
    const chunks = client.download(file.id);
    await pipeline(
      async function* () {
        for await (const data of chunks) {
          done += data.length;
          report(done);
          yield data;
        }
      },
      createWriteStream(out),
    );
  }
  console.log(`Downloaded "${file.name}" to ${out} (${formatBytes(file.size)}, every chunk checksum-verified)`);
}

async function list(): Promise<void> {
  const files = await client.list();
  if (!files.length) return console.log('No files yet. Try: npm run dfs -- upload <path>');
  const { replication } = await client.getConfig();
  console.log(`${'NAME'.padEnd(32)} ${'SIZE'.padStart(9)} ${'CHUNKS'.padStart(6)}  REPLICAS  HEALTH            ID`);
  for (const f of files) {
    console.log(
      `${f.name.slice(0, 32).padEnd(32)} ${formatBytes(f.size).padStart(9)} ${String(f.chunks.length).padStart(6)}  ${`${f.minReplicas}/${replication}`.padEnd(8)}  ${f.health.padEnd(16)}  ${f.id}`,
    );
  }
}

async function status(): Promise<void> {
  const s = await client.stats();
  const alive = s.nodes.filter((n) => n.alive).length;
  console.log(`Cluster: ${alive}/${s.nodes.length} nodes alive, replication ${s.config.replication}, chunk size ${formatBytes(s.config.chunkSize)}`);
  console.log(`Data:    ${s.files} files, ${formatBytes(s.logicalBytes)} logical, ${formatBytes(s.storedBytes)} on disk across replicas`);
  console.log(`Chunks:  ${s.chunks} total, ${s.underReplicated} under-replicated, ${s.lost} unavailable, ${s.repairs} repaired so far\n`);
  for (const n of s.nodes) {
    const state = n.alive ? 'ALIVE' : `DEAD (last seen ${Math.round(n.lastSeenMsAgo / 1000)}s ago)`;
    console.log(`  ${n.id.padEnd(10)} ${n.zone.padEnd(8)} ${state.padEnd(28)} ${String(n.chunks).padStart(5)} chunks  ${formatBytes(n.bytes).padStart(9)}`);
  }
  if (s.events.length) {
    console.log('\nRecent events:');
    for (const e of s.events.slice(0, 10)) console.log(`  ${new Date(e.time).toLocaleTimeString()}  ${e.level.toUpperCase().padEnd(5)} ${e.msg}`);
  }
}

try {
  switch (command) {
    case 'register':
    case 'login':
      await signIn(command, rest[0]);
      break;
    case 'logout': {
      const all = await loadCredentials();
      delete all[masterUrl];
      await saveCredentials(all);
      console.log('Signed out.');
      break;
    }
    case 'whoami': {
      const me = await client.me();
      console.log(`${me.username} (${me.role}) on ${masterUrl}: ${formatBytes(me.usedBytes)} used${me.quotaBytes ? ` of ${formatBytes(me.quotaBytes)}` : ''}`);
      break;
    }
    case 'upload':
      if (!rest[0]) throw new Error('upload needs a file path');
      await upload(rest[0]);
      break;
    case 'download':
      if (!rest[0]) throw new Error('download needs a file id or name');
      await download(rest[0], rest[1]);
      break;
    case 'ls':
      await list();
      break;
    case 'rm': {
      if (!rest[0]) throw new Error('rm needs a file id or name');
      const f = await client.resolve(rest[0]);
      await client.remove(f.id);
      console.log(`Deleted "${f.name}"`);
      break;
    }
    case 'share': {
      if (!rest[0]) throw new Error('share needs a file id or name');
      const f = await client.resolve(rest[0]);
      const s = await client.share(f.id, hoursFlag ? Number(hoursFlag) : undefined);
      console.log(`Public link for "${f.name}"${s.expiresAt ? ` (expires ${new Date(s.expiresAt).toLocaleString()})` : ''}:`);
      console.log(`  ${masterUrl}${s.path}`);
      break;
    }
    case 'status':
      await status();
      break;
    default:
      console.log(USAGE);
      process.exitCode = command && command !== 'help' ? 1 : 0;
  }
} catch (err) {
  const e = err as Error & { cause?: { code?: string }; status?: number };
  if (e.cause?.code === 'ECONNREFUSED') console.error(`Cannot reach the metadata server at ${masterUrl}. Is the cluster running? (npm run cluster)`);
  else if (e.status === 401) console.error('Not signed in. Run: npm run dfs -- login <username>   (or register <username>)');
  else console.error(`Error: ${e.message}`);
  process.exitCode = 1;
}
