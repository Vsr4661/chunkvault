import { createServer } from 'node:http';
import type { IncomingMessage } from 'node:http';
import { mkdir, readdir, readFile, rename, rm, stat, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import type { AddressInfo } from 'node:net';
import { HttpError, Router, bytesBody, jsonInit, readBody, readJson, requestJson, sendJson } from '../shared/http.ts';
import { receiptFor, safeEqual, signGrant, verifyGrant } from '../shared/auth.ts';
import { CHUNK_ID_RE, log, sha256, shortId } from '../shared/util.ts';
import type { Heartbeat, HeartbeatReply, PutReply } from '../shared/types.ts';

export const CLUSTER_HEADER = 'x-cluster-secret';
export const GRANT_HEADER = 'x-dfs-grant';

export interface StorageNodeOptions {
  id: string;
  dataDir: string;
  masterUrl: string;
  /** Shared secret: authenticates cluster-internal calls and verifies grants signed by the metadata server. */
  secret: string;
  /** Failure domain (rack / availability zone). Replicas are spread across zones. */
  zone?: string;
  port?: number;
  host?: string;
  /** URL other machines use to reach this node. Defaults to http://host:port. */
  publicUrl?: string;
  heartbeatMs?: number;
  /** How often every stored chunk is re-read and checked against its hash. */
  scrubMs?: number;
}

export interface StorageNode {
  id: string;
  url: string;
  zone: string;
  dataDir: string;
  chunkIds(): string[];
  chunkPath(chunkId: string): string;
  close(): Promise<void>;
}

/**
 * A storage node ("chunk server"). It stores chunks on local disk, named by
 * the SHA-256 of their content, and knows nothing about files or users: the
 * metadata server owns that. Clients may only read or write a chunk when they
 * present a grant the metadata server signed for that exact chunk, so the
 * node can enforce access control without a round trip to the metadata server.
 */
export async function startStorageNode(opts: StorageNodeOptions): Promise<StorageNode> {
  const who = opts.id;
  const zone = opts.zone ?? 'default';
  const host = opts.host ?? '127.0.0.1';
  const heartbeatMs = opts.heartbeatMs ?? 2000;
  const scrubMs = opts.scrubMs ?? 30_000;
  const chunksDir = join(opts.dataDir, 'chunks');
  await mkdir(chunksDir, { recursive: true });

  const pathOf = (id: string) => join(chunksDir, id.slice(0, 2), id);

  /** chunk id -> size in bytes */
  const chunks = new Map<string, number>();
  for (const dir of await readdir(chunksDir)) {
    for (const name of await readdir(join(chunksDir, dir))) {
      const full = join(chunksDir, dir, name);
      if (CHUNK_ID_RE.test(name)) chunks.set(name, (await stat(full)).size);
      else await rm(full, { force: true }); // leftover temp file from a crash mid-write
    }
  }

  let url = '';
  /** Simulated outage: refuse traffic and stop heartbeating. */
  let down = false;

  const totalBytes = () => [...chunks.values()].reduce((a, b) => a + b, 0);
  const internalHeaders = { [CLUSTER_HEADER]: opts.secret };

  function isInternal(req: IncomingMessage): boolean {
    const given = req.headers[CLUSTER_HEADER];
    return typeof given === 'string' && safeEqual(given, opts.secret);
  }
  function requireInternal(req: IncomingMessage): void {
    if (!isInternal(req)) throw new HttpError(403, 'cluster-internal endpoint');
  }
  function requireGrant(req: IncomingMessage, url: URL, scope: 'r' | 'w', id: string): void {
    if (isInternal(req)) return;
    const grant = (req.headers[GRANT_HEADER] as string | undefined) ?? url.searchParams.get('grant');
    if (!verifyGrant(opts.secret, scope, id, grant)) {
      throw new HttpError(403, `missing or expired ${scope === 'r' ? 'read' : 'write'} grant for this chunk`);
    }
  }

  function assertId(id: string): void {
    if (!CHUNK_ID_RE.test(id)) throw new HttpError(400, 'chunk id must be a sha256 hex digest');
  }

  async function store(id: string, data: Buffer): Promise<void> {
    if (sha256(data) !== id) throw new HttpError(400, 'checksum mismatch: data does not match chunk id');
    if (chunks.has(id)) return; // content-addressed, so an existing copy is identical
    const path = pathOf(id);
    await mkdir(dirname(path), { recursive: true });
    // Write to a temp file then rename, so a crash never leaves a half-written chunk.
    const tmp = `${path}.tmp-${process.pid}-${Math.random().toString(36).slice(2)}`;
    await writeFile(tmp, data);
    await rename(tmp, path);
    chunks.set(id, data.length);
  }

  /** Reads a chunk and verifies it. A corrupt copy is deleted so the cluster re-replicates it. */
  async function load(id: string): Promise<Buffer> {
    if (!chunks.has(id)) throw new HttpError(404, 'chunk not found');
    let data: Buffer;
    try {
      data = await readFile(pathOf(id));
    } catch {
      chunks.delete(id);
      throw new HttpError(404, 'chunk missing on disk');
    }
    if (sha256(data) !== id) {
      log(who, `chunk ${shortId(id)} failed its checksum: deleting the corrupt copy`);
      chunks.delete(id);
      await rm(pathOf(id), { force: true });
      throw new HttpError(500, 'chunk was corrupt and has been removed');
    }
    return data;
  }

  async function remove(id: string): Promise<void> {
    chunks.delete(id);
    await rm(pathOf(id), { force: true });
  }

  /** Sends a chunk to `targets[0]`, which forwards it down the rest of the chain. Skips dead links. */
  async function forward(id: string, data: Buffer, targets: string[]): Promise<PutReply> {
    const reply: PutReply = { stored: [], errors: [] };
    for (let i = 0; i < targets.length; i++) {
      try {
        const r = await requestJson<PutReply>(
          `${targets[i]}/chunks/${id}`,
          {
            method: 'PUT',
            body: bytesBody(data),
            headers: {
              'content-type': 'application/octet-stream',
              'x-forward': targets.slice(i + 1).join(','),
              [GRANT_HEADER]: signGrant(opts.secret, 'w', id, 60_000),
            },
          },
          30_000,
        );
        reply.stored.push(...r.stored);
        reply.errors.push(...r.errors);
        return reply;
      } catch (err) {
        reply.errors.push(`${targets[i]}: ${(err as Error).message}`);
      }
    }
    return reply;
  }

  const router = new Router()
    .add('GET', '/health', (_req, res) => {
      sendJson(res, 200, { id: opts.id, zone, chunks: chunks.size, bytes: totalBytes() });
    })
    // Write pipeline: store locally, then forward along the x-forward chain.
    .add('PUT', '/chunks/:id', async (req, res, [id], url) => {
      assertId(id!);
      requireGrant(req, url, 'w', id!);
      const data = await readBody(req);
      await store(id!, data);
      const chain = String(req.headers['x-forward'] ?? '').split(',').filter(Boolean);
      const downstream = chain.length ? await forward(id!, data, chain) : { stored: [], errors: [] };
      const reply: PutReply = { stored: [opts.id, ...downstream.stored], errors: downstream.errors };
      const grant = req.headers[GRANT_HEADER];
      if (typeof grant === 'string') reply.receipt = receiptFor(opts.secret, id!, grant);
      sendJson(res, 200, reply);
    })
    .add('GET', '/chunks/:id', async (req, res, [id], url) => {
      assertId(id!);
      requireGrant(req, url, 'r', id!);
      const data = await load(id!);
      res.writeHead(200, { 'content-type': 'application/octet-stream', 'content-length': data.length });
      res.end(data);
    })
    .add('DELETE', '/chunks/:id', async (req, res, [id]) => {
      assertId(id!);
      requireInternal(req);
      await remove(id!);
      sendJson(res, 200, { ok: true });
    })
    // Re-replication: the metadata server asks a healthy holder to copy a chunk to a new node.
    .add('POST', '/chunks/:id/copy', async (req, res, [id]) => {
      assertId(id!);
      requireInternal(req);
      const { target } = await readJson<{ target?: string }>(req);
      if (!target) throw new HttpError(400, 'target is required');
      const data = await load(id!);
      const reply = await forward(id!, data, [target]);
      if (!reply.stored.length) throw new HttpError(502, reply.errors.join('; '));
      sendJson(res, 200, reply);
    })
    // ---- Failure injection, for demos and tests (cluster-internal only) ----
    .add('POST', '/admin/fail', async (req, res) => {
      requireInternal(req);
      const body = await readJson<{ down?: boolean }>(req);
      down = body.down ?? true;
      log(who, down ? 'SIMULATED FAILURE: refusing all traffic' : 'recovered from simulated failure');
      sendJson(res, 200, { down });
    })
    .add('POST', '/admin/corrupt/:id', async (req, res, [id]) => {
      requireInternal(req);
      assertId(id!);
      if (!chunks.has(id!)) throw new HttpError(404, 'chunk not found');
      const data = await readFile(pathOf(id!));
      data[0] = data[0]! ^ 0xff; // flip bits in the first byte, as a failing disk might
      await writeFile(pathOf(id!), data);
      sendJson(res, 200, { corrupted: id });
    });

  const server = createServer(async (req, res) => {
    const path = (req.url ?? '/').split('?')[0]!;
    if (down && !path.startsWith('/admin/')) {
      req.resume();
      sendJson(res, 503, { error: `${opts.id} is down (simulated failure)` });
      return;
    }
    if (!(await router.handle(req, res))) sendJson(res, 404, { error: 'not found' });
  });

  await new Promise<void>((resolve) => server.listen(opts.port ?? 0, host, resolve));
  const port = (server.address() as AddressInfo).port;
  url = opts.publicUrl ?? `http://${host === '0.0.0.0' ? '127.0.0.1' : host}:${port}`;

  let beating = false;
  let masterReachable = true;
  async function heartbeat(): Promise<void> {
    if (down || beating) return;
    beating = true;
    try {
      const body: Heartbeat = { id: opts.id, url, zone, chunks: [...chunks.keys()], bytes: totalBytes() };
      const init = jsonInit('POST', body);
      init.headers = { ...(init.headers as Record<string, string>), ...internalHeaders };
      const reply = await requestJson<HeartbeatReply>(`${opts.masterUrl}/api/nodes/heartbeat`, init, 5000);
      if (!masterReachable) log(who, 'reconnected to metadata server');
      masterReachable = true;
      for (const id of reply.deleteChunks ?? []) await remove(id);
      if (reply.deleteChunks?.length) log(who, `deleted ${reply.deleteChunks.length} chunk(s) as instructed by the metadata server`);
    } catch (err) {
      if (masterReachable) log(who, `cannot reach metadata server: ${(err as Error).message}`);
      masterReachable = false;
    } finally {
      beating = false;
    }
  }

  async function scrub(): Promise<void> {
    if (down) return;
    for (const id of [...chunks.keys()]) {
      try {
        await load(id);
      } catch {
        // load() already removed it; the metadata server will notice on the next heartbeat
      }
    }
  }

  const heartbeatTimer = setInterval(heartbeat, heartbeatMs);
  const scrubTimer = setInterval(scrub, scrubMs);
  await heartbeat();
  log(who, `storage node listening on ${url} in zone ${zone} (${chunks.size} chunks on disk)`);

  return {
    id: opts.id,
    url,
    zone,
    dataDir: opts.dataDir,
    chunkIds: () => [...chunks.keys()],
    chunkPath: pathOf,
    async close() {
      clearInterval(heartbeatTimer);
      clearInterval(scrubTimer);
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}
