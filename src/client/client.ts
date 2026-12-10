import { HttpError, bytesBody, jsonInit, requestJson } from '../shared/http.ts';
import { sha256, shortId } from '../shared/util.ts';
import type {
  AllocateReply,
  AuthReply,
  ClusterConfig,
  ClusterStats,
  CommitChunk,
  FileInfo,
  FileMeta,
  FileSummary,
  NodeStatus,
  PublicUser,
  PutReply,
  ShareInfo,
} from '../shared/types.ts';

export const CLUSTER_HEADER = 'x-cluster-secret';
export const GRANT_HEADER = 'x-dfs-grant';

export interface UploadResult extends FileMeta {
  uploadedChunks: number;
  dedupedChunks: number;
}

export interface ClientOptions {
  /** Session token from login/register. */
  token?: string;
  /** Cluster secret: acts as the system (used by the metadata server's own gateway). */
  clusterSecret?: string;
  /** Chunks uploaded or downloaded at the same time. */
  parallel?: number;
}

/** Splits a byte stream into fixed-size chunks (the last one may be shorter). */
export async function* chunkStream(source: AsyncIterable<Uint8Array>, chunkSize: number): AsyncGenerator<Buffer> {
  let parts: Buffer[] = [];
  let length = 0;
  for await (const piece of source) {
    let rest = Buffer.from(piece.buffer, piece.byteOffset, piece.byteLength);
    while (rest.length > 0) {
      const take = Math.min(chunkSize - length, rest.length);
      parts.push(rest.subarray(0, take));
      length += take;
      rest = rest.subarray(take);
      if (length === chunkSize) {
        yield Buffer.concat(parts);
        parts = [];
        length = 0;
      }
    }
  }
  if (length > 0) yield Buffer.concat(parts);
}

/**
 * Client for the cluster. Talks to the metadata server for *where* data lives
 * (and for permission, as signed grants), and directly to storage nodes for
 * the bytes themselves, so file data never flows through the metadata server.
 */
export class DfsClient {
  readonly masterUrl: string;
  token?: string;
  private readonly clusterSecret?: string;
  private readonly parallel: number;
  private config?: ClusterConfig;

  constructor(masterUrl: string, opts: ClientOptions = {}) {
    this.masterUrl = masterUrl.replace(/\/$/, '');
    this.token = opts.token;
    this.clusterSecret = opts.clusterSecret;
    this.parallel = opts.parallel ?? 4;
  }

  private authHeaders(): Record<string, string> {
    const h: Record<string, string> = {};
    if (this.token) h.authorization = `Bearer ${this.token}`;
    if (this.clusterSecret) h[CLUSTER_HEADER] = this.clusterSecret;
    return h;
  }

  /** Calls the metadata server's JSON API with this client's credentials. */
  api<T>(path: string, init: RequestInit = {}, timeoutMs?: number): Promise<T> {
    const headers = { ...(init.headers as Record<string, string> | undefined), ...this.authHeaders() };
    return requestJson<T>(`${this.masterUrl}/api${path}`, { ...init, headers }, timeoutMs);
  }

  async getConfig(): Promise<ClusterConfig> {
    this.config ??= await this.api<ClusterConfig>('/config');
    return this.config;
  }

  // ------------------------------------------------------------------ accounts

  async register(username: string, password: string): Promise<AuthReply> {
    const reply = await this.api<AuthReply>('/auth/register', jsonInit('POST', { username, password }));
    this.token = reply.token;
    return reply;
  }

  async login(username: string, password: string): Promise<AuthReply> {
    const reply = await this.api<AuthReply>('/auth/login', jsonInit('POST', { username, password }));
    this.token = reply.token;
    return reply;
  }

  me(): Promise<PublicUser> {
    return this.api<PublicUser>('/auth/me');
  }

  // -------------------------------------------------------------------- upload

  /**
   * Uploads a stream. Up to `parallel` chunks are in flight at once; memory use
   * stays bounded at roughly parallel x chunkSize however big the file is.
   */
  async upload(
    name: string,
    source: AsyncIterable<Uint8Array>,
    onProgress?: (bytesDone: number) => void,
  ): Promise<UploadResult> {
    const { chunkSize, writeQuorum } = await this.getConfig();
    const results: Promise<CommitChunk & { deduped: boolean }>[] = [];
    const inflight = new Set<Promise<unknown>>();
    let done = 0;

    for await (const data of chunkStream(source, chunkSize)) {
      const id = sha256(data);
      const p = this.putChunk(id, data, writeQuorum).then((r) => {
        done += data.length;
        onProgress?.(done);
        return { id, size: data.length, nodes: r.nodes, receipt: r.receipt, deduped: r.deduped };
      });
      results.push(p);
      const tracked: Promise<unknown> = p.finally(() => inflight.delete(tracked));
      tracked.catch(() => {}); // surfaced through `results`
      inflight.add(tracked);
      if (inflight.size >= this.parallel) await Promise.race(inflight).catch(() => {});
    }

    const chunks = await Promise.all(results);
    const size = chunks.reduce((a, c) => a + c.size, 0);
    const meta = await this.api<FileMeta>(
      '/files',
      jsonInit('POST', { name, size, chunks: chunks.map(({ id, size, nodes, receipt }) => ({ id, size, nodes, receipt })) }),
    );
    const dedupedChunks = chunks.filter((c) => c.deduped).length;
    return { ...meta, uploadedChunks: chunks.length - dedupedChunks, dedupedChunks };
  }

  /**
   * Stores one chunk. The metadata server picks the replica set and signs a
   * write grant; we send the bytes to the first node, which pipelines them to
   * the next, and so on. If the head of the pipeline is unreachable we retry
   * with the next node as head.
   */
  private async putChunk(
    id: string,
    data: Buffer,
    writeQuorum: number,
  ): Promise<{ nodes: string[]; deduped: boolean; receipt?: string }> {
    const alloc = await this.api<AllocateReply>('/chunks/allocate', jsonInit('POST', { chunkId: id }));
    if (alloc.alreadyStored) return { nodes: alloc.nodes.map((n) => n.id), deduped: true };

    const needed = Math.min(writeQuorum, alloc.nodes.length);
    let lastError = 'no storage nodes assigned';
    for (let i = 0; i < alloc.nodes.length; i++) {
      const order = [...alloc.nodes.slice(i), ...alloc.nodes.slice(0, i)];
      try {
        const reply = await requestJson<PutReply>(
          `${order[0]!.url}/chunks/${id}`,
          {
            method: 'PUT',
            body: bytesBody(data),
            headers: {
              'content-type': 'application/octet-stream',
              'x-forward': order.slice(1).map((n) => n.url).join(','),
              [GRANT_HEADER]: alloc.grant,
            },
          },
          60_000,
        );
        if (reply.stored.length >= needed) return { nodes: reply.stored, deduped: false, receipt: reply.receipt };
        lastError = `only ${reply.stored.length}/${needed} replicas acknowledged (${reply.errors.join('; ')})`;
      } catch (err) {
        lastError = (err as Error).message;
      }
    }
    throw new Error(`could not store chunk ${shortId(id)}: ${lastError}`);
  }

  // ------------------------------------------------------------------ download

  info(fileId: string): Promise<FileInfo> {
    return this.api<FileInfo>(`/files/${encodeURIComponent(fileId)}`);
  }

  /**
   * Streams a file's bytes in order, optionally only bytes `start`..`end`
   * (inclusive), fetching only the chunks that overlap that range. Fetches a
   * few chunks ahead in parallel. Each chunk is read from the first replica
   * whose data matches its hash; if every known replica fails, locations are
   * refreshed once (the cluster may have re-replicated it) before giving up.
   */
  async *download(fileId: string, range?: { start: number; end: number }): AsyncGenerator<Buffer> {
    let info = await this.info(fileId);
    const start = range?.start ?? 0;
    const end = range?.end ?? info.size - 1;
    if (info.size === 0 || end < start) return;

    // Which chunks overlap the range, and where each one starts in the file.
    const wanted: { index: number; offset: number }[] = [];
    let offset = 0;
    info.chunkSizes.forEach((size, index) => {
      if (offset + size > start && offset <= end) wanted.push({ index, offset });
      offset += size;
    });

    let refreshing: Promise<FileInfo> | undefined;
    const refresh = () => (refreshing ??= this.info(fileId).then((fresh) => (info = fresh)));

    const fetchAt = async (index: number): Promise<Buffer> => {
      const first = await this.fetchChunk(info.locations[index]!);
      if (first) return first;
      const fresh = await refresh();
      const second = await this.fetchChunk(fresh.locations[index]!);
      if (second) return second;
      throw new Error(`chunk ${index} (${shortId(info.chunks[index]!)}) is unavailable: no live replica has a valid copy`);
    };

    const inflight: Promise<Buffer>[] = [];
    let next = 0;
    while (next < wanted.length || inflight.length > 0) {
      while (inflight.length < this.parallel && next < wanted.length) {
        const p = fetchAt(wanted[next++]!.index);
        p.catch(() => {}); // surfaced when awaited below
        inflight.push(p);
      }
      const position = wanted[next - inflight.length]!;
      const data = await inflight.shift()!;
      const from = Math.max(start - position.offset, 0);
      const to = Math.min(end - position.offset + 1, data.length);
      yield from === 0 && to === data.length ? data : data.subarray(from, to);
    }
  }

  private async fetchChunk(location: FileInfo['locations'][number]): Promise<Buffer | null> {
    for (const node of location.nodes) {
      try {
        const res = await fetch(`${node.url}/chunks/${location.id}`, {
          headers: { [GRANT_HEADER]: location.grant },
          signal: AbortSignal.timeout(30_000),
        });
        if (!res.ok) continue;
        const data = Buffer.from(await res.arrayBuffer());
        if (sha256(data) === location.id) return data; // never trust a replica without checking
      } catch {
        // node unreachable: try the next replica
      }
    }
    return null;
  }

  // --------------------------------------------------------------------- files

  list(): Promise<FileSummary[]> {
    return this.api<FileSummary[]>('/files');
  }

  /** Accepts a file id or a file name (newest file with that name wins). */
  async resolve(idOrName: string): Promise<FileSummary> {
    const files = await this.list();
    const match =
      files.find((f) => f.id === idOrName) ??
      files.filter((f) => f.name === idOrName).sort((a, b) => b.createdAt.localeCompare(a.createdAt))[0];
    if (!match) throw new HttpError(404, `no file with id or name "${idOrName}"`);
    return match;
  }

  async remove(fileId: string): Promise<void> {
    await this.api(`/files/${encodeURIComponent(fileId)}`, { method: 'DELETE' });
  }

  share(fileId: string, expiresInHours?: number): Promise<ShareInfo> {
    return this.api<ShareInfo>(
      `/files/${encodeURIComponent(fileId)}/shares`,
      jsonInit('POST', { expiresInHours: expiresInHours ?? null }),
    );
  }

  shares(fileId: string): Promise<ShareInfo[]> {
    return this.api<ShareInfo[]>(`/files/${encodeURIComponent(fileId)}/shares`);
  }

  async revokeShare(token: string): Promise<void> {
    await this.api(`/shares/${encodeURIComponent(token)}`, { method: 'DELETE' });
  }

  // ------------------------------------------------------------------- cluster

  nodes(): Promise<NodeStatus[]> {
    return this.api<NodeStatus[]>('/nodes');
  }

  stats(): Promise<ClusterStats> {
    return this.api<ClusterStats>('/stats');
  }
}
