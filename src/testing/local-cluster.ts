import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { startMaster } from '../master/server.ts';
import type { Master, MasterOptions } from '../master/server.ts';
import { startStorageNode } from '../node/server.ts';
import type { StorageNode } from '../node/server.ts';
import { DfsClient } from '../client/client.ts';
import { sleep } from '../shared/util.ts';

export const TEST_SECRET = 'test-cluster-secret';
export const ADMIN = { username: 'admin', password: 'admin-password' };

export interface LocalClusterOptions extends Partial<MasterOptions> {
  nodes?: number;
  /** Zone per node index; defaults to everyone in "default". */
  zones?: string[];
  heartbeatMs?: number;
  scrubMs?: number;
  dir?: string;
}

/**
 * An in-process cluster with fast timings, for tests and the demo script.
 * Nodes are real HTTP servers on random ports with their own data directories.
 * An admin account is created and `client` is signed in as it.
 */
export async function startLocalCluster(opts: LocalClusterOptions = {}) {
  const dir = opts.dir ?? (await mkdtemp(join(tmpdir(), 'dfs-')));
  const heartbeatMs = opts.heartbeatMs ?? 150;
  const masterOpts: MasterOptions = {
    dataDir: join(dir, 'master'),
    secret: TEST_SECRET,
    replication: 3,
    chunkSize: 64 * 1024,
    deadAfterMs: 600,
    repairMs: 200,
    ...opts,
  };
  let master: Master = await startMaster(masterOpts);
  const masterPort = new URL(master.url).port;
  const nodes: (StorageNode | null)[] = [];

  async function startNode(i: number): Promise<StorageNode> {
    const node = await startStorageNode({
      id: `node-${i + 1}`,
      secret: TEST_SECRET,
      zone: opts.zones?.[i],
      dataDir: join(dir, `node-${i + 1}`),
      masterUrl: master.url,
      heartbeatMs,
      scrubMs: opts.scrubMs ?? 60_000,
    });
    nodes[i] = node;
    return node;
  }
  for (let i = 0; i < (opts.nodes ?? 4); i++) await startNode(i);

  const client = new DfsClient(master.url);
  await client.register(ADMIN.username, ADMIN.password);

  return {
    dir,
    get master() {
      return master;
    },
    nodes,
    client,
    /** A new signed-in non-admin user. */
    async newUser(username: string, password = 'user-password') {
      const c = new DfsClient(master.url);
      await c.register(username, password);
      return c;
    },
    /** Hard-stops a node: its server closes and its heartbeats stop. */
    async killNode(i: number) {
      await nodes[i]?.close();
      nodes[i] = null;
    },
    /** Starts a node again on its old data directory (new port). */
    restartNode: startNode,
    /** Restarts the metadata server on the same port and data directory. */
    async restartMaster() {
      await master.close();
      master = await startMaster({ ...masterOpts, port: Number(masterPort) });
    },
    async stop() {
      await Promise.all(nodes.map((n) => n?.close()));
      await master.close();
      if (!opts.dir) await rm(dir, { recursive: true, force: true });
    },
  };
}

export async function waitFor<T>(
  check: () => Promise<T | false | undefined | null> | T | false | undefined | null,
  timeoutMs = 10_000,
  label = 'condition',
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const result = await check();
    if (result) return result;
    if (Date.now() > deadline) throw new Error(`timed out after ${timeoutMs}ms waiting for ${label}`);
    await sleep(50);
  }
}
