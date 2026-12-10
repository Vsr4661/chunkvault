import { createServer } from 'node:http';
import type { IncomingMessage, ServerResponse } from 'node:http';
import { mkdir, readFile } from 'node:fs/promises';
import { once } from 'node:events';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomUUID } from 'node:crypto';
import type { AddressInfo } from 'node:net';
import { HttpError, Router, jsonInit, readJson, requestJson, sendJson } from '../shared/http.ts';
import {
  hashPassword,
  randomToken,
  receiptFor,
  safeEqual,
  signGrant,
  signToken,
  verifyGrant,
  verifyPassword,
  verifyToken,
} from '../shared/auth.ts';
import { HashRing } from '../shared/ring.ts';
import { isInlineSafe, mimeFor } from '../shared/mime.ts';
import { CHUNK_ID_RE, formatBytes, log, shortId, shuffle } from '../shared/util.ts';
import { DfsClient } from '../client/client.ts';
import { MetadataStore } from './store.ts';
import type { ShareRecord, UserRecord } from './store.ts';
import { chooseReplicas } from './placement.ts';
import type {
  AllocateReply,
  AuthReply,
  ClusterConfig,
  ClusterEvent,
  ClusterStats,
  CommitChunk,
  FileInfo,
  FileMeta,
  FileSummary,
  Health,
  Heartbeat,
  HeartbeatReply,
  NodeRef,
  NodeStatus,
  PublicShare,
  PublicUser,
  ShareInfo,
} from '../shared/types.ts';

export const CLUSTER_HEADER = 'x-cluster-secret';

export interface MasterOptions {
  dataDir: string;
  /** Shared with every storage node. Signs sessions, grants and receipts. */
  secret: string;
  port?: number;
  host?: string;
  publicUrl?: string;
  /** Copies kept of every chunk. */
  replication?: number;
  chunkSize?: number;
  /** Replicas that must acknowledge a write before the client moves on. */
  writeQuorum?: number;
  /** A node that has not sent a heartbeat for this long is declared dead. */
  deadAfterMs?: number;
  /** How often the repair loop scans for under- and over-replicated chunks. */
  repairMs?: number;
  /** Max chunk copies started per repair pass, so recovery does not flood the network. */
  repairBatch?: number;
  /** How long an allocated-but-uncommitted chunk is protected from garbage collection. */
  pendingTtlMs?: number;
  /** Whether anyone may create an account. The first account is always allowed and becomes admin. */
  allowSignup?: boolean;
  /** Storage limit per non-admin user, in bytes. null = unlimited. */
  userQuotaBytes?: number | null;
  /** Operation-log entries between snapshots. */
  compactEvery?: number;
  sessionTtlMs?: number;
}

export interface Master {
  url: string;
  close(): Promise<void>;
}

interface NodeState {
  id: string;
  url: string;
  zone: string;
  lastSeen: number;
  alive: boolean;
  chunks: Set<string>;
  bytes: number;
  /** Deletions to hand to the node on its next heartbeat. */
  pendingDeletes: Set<string>;
  /** Chunks we know were just written here; a heartbeat sent a moment earlier may not list them yet. */
  recent: Map<string, number>;
}

type Principal = { kind: 'system' } | { kind: 'user'; user: UserRecord };

const PUBLIC_DIR = fileURLToPath(new URL('../../public/', import.meta.url));
const USERNAME_RE = /^[a-zA-Z0-9_.-]{3,32}$/;
const ASSET_TYPES: Record<string, string> = {
  css: 'text/css; charset=utf-8',
  js: 'text/javascript; charset=utf-8',
  svg: 'image/svg+xml',
  png: 'image/png',
  ico: 'image/x-icon',
};
const HTML_HEADERS = {
  'content-type': 'text/html; charset=utf-8',
  'content-security-policy':
    "default-src 'self'; img-src 'self' blob: data:; media-src 'self' blob:; style-src 'self' 'unsafe-inline'; frame-src 'self'; object-src 'none'; base-uri 'none'; frame-ancestors 'none'",
  'x-content-type-options': 'nosniff',
  'referrer-policy': 'no-referrer',
};

/**
 * The metadata server ("master" in GFS, "NameNode" in HDFS).
 *
 * It owns the namespace (users, files -> ordered chunk ids, share links),
 * made durable by an operation log. Chunk *locations* are deliberately not
 * persisted: they are rebuilt from node heartbeats, so the nodes are always
 * the source of truth for what they actually hold. File bytes never pass
 * through here, except via the optional HTTP gateway for browsers.
 */
export async function startMaster(opts: MasterOptions): Promise<Master> {
  const secret = opts.secret;
  const replication = opts.replication ?? 3;
  const config: ClusterConfig = {
    replication,
    chunkSize: opts.chunkSize ?? 1024 * 1024,
    writeQuorum: opts.writeQuorum ?? Math.min(2, replication),
    allowSignup: opts.allowSignup ?? true,
  };
  const deadAfterMs = opts.deadAfterMs ?? 6000;
  const repairMs = opts.repairMs ?? 3000;
  const repairBatch = opts.repairBatch ?? 32;
  const pendingTtlMs = opts.pendingTtlMs ?? 10 * 60_000;
  const quota = opts.userQuotaBytes === undefined ? 1024 ** 3 : opts.userQuotaBytes;
  const sessionTtlMs = opts.sessionTtlMs ?? 7 * 24 * 3600_000;
  const host = opts.host ?? '127.0.0.1';
  const startedAt = Date.now();

  // ---------------------------------------------------------------- state
  await mkdir(opts.dataDir, { recursive: true });
  const store = await MetadataStore.open(opts.dataDir, opts.compactEvery);
  /** chunk id -> number of files referencing it (identical content is stored once). */
  const refs = new Map<string, number>();
  /** owner -> chunk id -> references from that owner's files. */
  const ownerRefs = new Map<string, Map<string, number>>();
  /** `${user}\0${chunk}` -> allocation; protects in-flight uploads from GC and remembers the write grant. */
  const pending = new Map<string, { at: number; grant: string }>();
  const pendingChunks = new Map<string, number>();
  const nodes = new Map<string, NodeState>();
  const events: ClusterEvent[] = [];
  const lostReported = new Set<string>();
  const counters = { uploads: 0, downloads: 0, repairs: 0, logins: 0, failedLogins: 0 };

  for (const f of store.files.values()) indexFile(f, +1);

  function event(level: ClusterEvent['level'], msg: string): void {
    events.push({ time: Date.now(), level, msg });
    if (events.length > 200) events.shift();
    log('master', msg);
  }
  if (store.files.size || store.users.size) {
    event('info', `restored ${store.files.size} file(s) and ${store.users.size} account(s) from the operation log`);
  }

  function indexFile(f: FileMeta, delta: 1 | -1): string[] {
    const freed: string[] = [];
    let mine = ownerRefs.get(f.owner);
    if (!mine) ownerRefs.set(f.owner, (mine = new Map()));
    for (const c of f.chunks) {
      const left = (refs.get(c) ?? 0) + delta;
      if (left > 0) refs.set(c, left);
      else {
        refs.delete(c);
        freed.push(c);
      }
      const own = (mine.get(c) ?? 0) + delta;
      if (own > 0) mine.set(c, own);
      else mine.delete(c);
    }
    return freed;
  }

  // -------------------------------------------------------------- helpers
  const now = () => Date.now();
  const aliveNodes = () => [...nodes.values()].filter((n) => n.alive);
  const ref = (n: NodeState): NodeRef => ({ id: n.id, url: n.url, zone: n.zone });
  const holders = (chunk: string) => aliveNodes().filter((n) => n.chunks.has(chunk));
  const zoneOf = (id: string) => nodes.get(id)?.zone ?? 'default';

  let ringKey = '';
  let ring = new HashRing([]);
  function currentRing(): HashRing {
    const ids = aliveNodes().map((n) => n.id).sort();
    const key = ids.join(',');
    if (key !== ringKey) {
      ring = new HashRing(ids);
      ringKey = key;
    }
    return ring;
  }

  function summarize(f: FileMeta): FileSummary {
    const counts = f.chunks.map((c) => holders(c).length);
    const minReplicas = counts.length ? Math.min(...counts) : replication;
    const target = Math.min(replication, Math.max(aliveNodes().length, 1));
    const health: Health =
      minReplicas === 0 ? 'unavailable' : minReplicas < target ? 'under-replicated' : minReplicas < replication ? 'degraded' : 'healthy';
    const shares = [...store.shares.values()].filter((s) => s.fileId === f.id && !expired(s)).length;
    return { ...f, minReplicas, health, shares };
  }

  function markStored(n: NodeState, chunk: string): void {
    n.chunks.add(chunk);
    n.recent.set(chunk, now());
  }

  const expired = (s: ShareRecord) => s.expiresAt !== null && Date.parse(s.expiresAt) < now();

  function usedBytes(username: string): number {
    let total = 0;
    for (const f of store.files.values()) if (f.owner === username) total += f.size;
    return total;
  }

  function publicUser(u: UserRecord): PublicUser {
    return {
      username: u.username,
      role: u.role,
      createdAt: u.createdAt,
      usedBytes: usedBytes(u.username),
      quotaBytes: u.role === 'admin' ? null : quota,
    };
  }

  function nodeStatus(n: NodeState): NodeStatus {
    return { id: n.id, url: n.url, zone: n.zone, alive: n.alive, lastSeenMsAgo: now() - n.lastSeen, chunks: n.chunks.size, bytes: n.bytes };
  }

  // ----------------------------------------------------------------- auth
  function principal(req: IncomingMessage): Principal | null {
    const internal = req.headers[CLUSTER_HEADER];
    if (typeof internal === 'string' && safeEqual(internal, secret)) return { kind: 'system' };
    const header = req.headers.authorization;
    if (!header?.startsWith('Bearer ')) return null;
    const payload = verifyToken<{ sub: string }>(secret, header.slice(7));
    const user = payload && store.users.get(payload.sub);
    return user ? { kind: 'user', user } : null;
  }

  function requireAuth(req: IncomingMessage): Principal {
    const p = principal(req);
    if (!p) throw new HttpError(401, 'sign in required');
    return p;
  }

  function requireAdmin(req: IncomingMessage): Principal {
    const p = requireAuth(req);
    if (p.kind === 'user' && p.user.role !== 'admin') throw new HttpError(403, 'admin only');
    return p;
  }

  function requireCluster(req: IncomingMessage): void {
    if (requireAuth(req).kind !== 'system') throw new HttpError(403, 'cluster-internal endpoint');
  }

  const isPrivileged = (p: Principal) => p.kind === 'system' || p.user.role === 'admin';
  const ownerName = (p: Principal) => (p.kind === 'user' ? p.user.username : '');

  /** Returns the file if the caller may see it. Hides existence from others with a 404. */
  function accessibleFile(p: Principal, id: string): FileMeta {
    const f = store.files.get(id);
    if (!f || !(isPrivileged(p) || f.owner === ownerName(p))) throw new HttpError(404, 'file not found');
    return f;
  }

  function issueSession(u: UserRecord): AuthReply {
    return { token: signToken(secret, { sub: u.username }, sessionTtlMs), user: publicUser(u) };
  }

  /** Simple fixed-window limiter for login/signup, per client IP. */
  const attempts = new Map<string, { count: number; resetAt: number }>();
  function rateLimit(req: IncomingMessage): void {
    const ip = String(req.headers['x-forwarded-for'] ?? req.socket.remoteAddress ?? '?').split(',')[0]!.trim();
    const entry = attempts.get(ip);
    if (!entry || entry.resetAt < now()) {
      attempts.set(ip, { count: 1, resetAt: now() + 60_000 });
      return;
    }
    if (++entry.count > 20) throw new HttpError(429, 'too many attempts; try again in a minute');
  }

  // ------------------------------------------------- failure detection & repair
  /**
   * Runs every `repairMs`:
   *  1. Declares nodes dead when their heartbeats stop.
   *  2. For each chunk with fewer than R live copies, copies it from a healthy
   *     holder to the best node that lacks it (zone-aware, then ring order).
   *  3. For each chunk with more than R copies (a dead node came back), drops
   *     the extras, keeping the most zone-diverse set.
   */
  let repairing = false;
  async function repairPass(): Promise<void> {
    if (repairing) return;
    repairing = true;
    try {
      for (const n of nodes.values()) {
        if (n.alive && now() - n.lastSeen > deadAfterMs) {
          n.alive = false;
          event('warn', `${n.id} missed heartbeats for ${deadAfterMs / 1000}s: marked DEAD`);
        }
      }
      // After a restart, give every node a chance to report before judging replica counts.
      if (now() - startedAt < deadAfterMs) return;

      const alive = aliveNodes();
      if (alive.length === 0) return;
      const r = currentRing();
      const target = Math.min(replication, alive.length);
      const jobs: Promise<boolean>[] = [];
      let surplus = 0;

      for (const chunk of refs.keys()) {
        const have = holders(chunk);
        if (have.length === 0) {
          if (!lostReported.has(chunk)) {
            lostReported.add(chunk);
            event('error', `chunk ${shortId(chunk)} has no live replica: data unavailable until a holder returns`);
          }
          continue;
        }
        lostReported.delete(chunk);

        if (have.length < target && jobs.length < repairBatch) {
          const haveIds = have.map((n) => n.id);
          const destinations = chooseReplicas(r.pick(chunk, alive.length), target - have.length, zoneOf, haveIds);
          for (const destId of destinations) {
            if (jobs.length >= repairBatch) break;
            const source = have[jobs.length % have.length]!;
            jobs.push(copyChunk(chunk, source, nodes.get(destId)!));
          }
        } else if (have.length > replication) {
          const preference = r.pick(chunk, alive.length).filter((id) => have.some((n) => n.id === id));
          const keep = new Set(chooseReplicas(preference, replication, zoneOf));
          for (const extra of have.filter((n) => !keep.has(n.id))) {
            extra.pendingDeletes.add(chunk);
            extra.chunks.delete(chunk);
            extra.recent.delete(chunk);
            surplus++;
          }
        }
      }

      if (jobs.length) {
        const results = await Promise.all(jobs);
        const ok = results.filter(Boolean).length;
        counters.repairs += ok;
        event(ok === jobs.length ? 'info' : 'warn', `re-replicated ${ok}/${jobs.length} chunk copies to restore replication factor ${replication}`);
      }
      if (surplus) event('info', `removing ${surplus} surplus replica(s) left by a node that came back`);
    } finally {
      repairing = false;
    }
  }

  async function copyChunk(chunk: string, source: NodeState, dest: NodeState): Promise<boolean> {
    try {
      const init = jsonInit('POST', { target: dest.url });
      init.headers = { ...(init.headers as Record<string, string>), [CLUSTER_HEADER]: secret };
      await requestJson(`${source.url}/chunks/${chunk}/copy`, init, 30_000);
      markStored(dest, chunk);
      return true;
    } catch (err) {
      log('master', `copy of ${shortId(chunk)} ${source.id} -> ${dest.id} failed: ${(err as Error).message}`);
      return false;
    }
  }

  // ------------------------------------------------------------ streaming
  let selfUrl = '';
  let systemClient: DfsClient;

  async function write(res: ServerResponse, data: Buffer): Promise<void> {
    if (!res.write(data)) await once(res, 'drain');
  }

  /** Parses a single `Range: bytes=a-b` header. Returns null when absent, 'invalid' when unsatisfiable. */
  function parseRange(header: string | undefined, size: number): { start: number; end: number } | null | 'invalid' {
    if (!header) return null;
    const m = /^bytes=(\d*)-(\d*)$/.exec(header.trim());
    if (!m || (m[1] === '' && m[2] === '')) return 'invalid';
    let start: number;
    let end: number;
    if (m[1] === '') {
      const suffix = Number(m[2]);
      start = Math.max(size - suffix, 0);
      end = size - 1;
    } else {
      start = Number(m[1]);
      end = m[2] === '' ? size - 1 : Math.min(Number(m[2]), size - 1);
    }
    return start > end || start >= size ? 'invalid' : { start, end };
  }

  /** Streams a file (or a byte range of it) through the gateway, reading chunks from storage nodes. */
  async function streamFile(req: IncomingMessage, res: ServerResponse, f: FileMeta, inline: boolean): Promise<void> {
    const range = parseRange(req.headers.range, f.size);
    if (range === 'invalid') {
      res.writeHead(416, { 'content-range': `bytes */${f.size}` });
      return void res.end();
    }
    const chunks = systemClient.download(f.id, range ?? undefined);
    // Fetch the first piece before sending headers, so an unavailable file returns a clean error.
    const first = await chunks.next();
    const showInline = inline && isInlineSafe(f.mime);
    const headers: Record<string, string | number> = {
      'content-type': showInline ? f.mime : 'application/octet-stream',
      'content-length': range ? range.end - range.start + 1 : f.size,
      'accept-ranges': 'bytes',
      'content-disposition': `${showInline ? 'inline' : 'attachment'}; filename*=UTF-8''${encodeURIComponent(f.name)}`,
      'x-content-type-options': 'nosniff',
      'cache-control': 'private, max-age=0',
    };
    if (showInline && f.mime.startsWith('text/')) headers['content-security-policy'] = 'sandbox';
    if (range) headers['content-range'] = `bytes ${range.start}-${range.end}/${f.size}`;
    res.writeHead(range ? 206 : 200, headers);
    if (!first.done) await write(res, first.value);
    for await (const data of chunks) await write(res, data);
    res.end();
    if (!range || range.start === 0) counters.downloads++;
  }

  function findShare(token: string): { share: ShareRecord; file: FileMeta } {
    const share = store.shares.get(token);
    const file = share && store.files.get(share.fileId);
    if (!share || !file) throw new HttpError(404, 'this link does not exist or was revoked');
    if (expired(share)) throw new HttpError(410, 'this link has expired');
    return { share, file };
  }

  function shareInfo(s: ShareRecord): ShareInfo {
    return { token: s.token, fileId: s.fileId, path: `/s/${s.token}`, createdAt: s.createdAt, expiresAt: s.expiresAt, downloads: s.downloads };
  }

  async function serveFile(res: ServerResponse, relative: string, headers: Record<string, string>): Promise<void> {
    try {
      const body = await readFile(join(PUBLIC_DIR, relative));
      res.writeHead(200, headers);
      res.end(body);
    } catch {
      sendJson(res, 404, { error: 'not found' });
    }
  }

  // --------------------------------------------------------------- routes
  const router = new Router()
    .add('GET', '/healthz', (_req, res) => sendJson(res, 200, { ok: true, uptimeMs: now() - startedAt }))

    .add('GET', '/metrics', (_req, res) => {
      let under = 0;
      let lost = 0;
      const target = Math.min(replication, Math.max(aliveNodes().length, 1));
      for (const c of refs.keys()) {
        const n = holders(c).length;
        if (n === 0) lost++;
        else if (n < target) under++;
      }
      const lines = [
        ['dfs_nodes_alive', 'gauge', aliveNodes().length],
        ['dfs_nodes_total', 'gauge', nodes.size],
        ['dfs_files', 'gauge', store.files.size],
        ['dfs_users', 'gauge', store.users.size],
        ['dfs_chunks', 'gauge', refs.size],
        ['dfs_chunks_under_replicated', 'gauge', under],
        ['dfs_chunks_unavailable', 'gauge', lost],
        ['dfs_bytes_logical', 'gauge', [...store.files.values()].reduce((a, f) => a + f.size, 0)],
        ['dfs_bytes_stored', 'gauge', aliveNodes().reduce((a, n) => a + n.bytes, 0)],
        ['dfs_uploads_total', 'counter', counters.uploads],
        ['dfs_downloads_total', 'counter', counters.downloads],
        ['dfs_repairs_total', 'counter', counters.repairs],
        ['dfs_logins_total', 'counter', counters.logins],
        ['dfs_failed_logins_total', 'counter', counters.failedLogins],
        ['dfs_oplog_entries', 'gauge', store.logLength],
      ] as const;
      const text = lines.map(([name, type, value]) => `# TYPE ${name} ${type}\n${name} ${value}`).join('\n') + '\n';
      res.writeHead(200, { 'content-type': 'text/plain; version=0.0.4' });
      res.end(text);
    })

    .add('GET', '/api/config', (_req, res) => sendJson(res, 200, { ...config, allowSignup: config.allowSignup || store.users.size === 0 }))

    // ---------------------------------------------------------- accounts
    .add('POST', '/api/auth/register', async (req, res) => {
      rateLimit(req);
      const { username = '', password = '' } = await readJson<{ username?: string; password?: string }>(req);
      const first = store.users.size === 0;
      if (!first && !config.allowSignup) throw new HttpError(403, 'sign-ups are disabled on this server');
      if (!USERNAME_RE.test(username)) throw new HttpError(400, 'username must be 3-32 letters, digits, dots, dashes or underscores');
      if (password.length < 8) throw new HttpError(400, 'password must be at least 8 characters');
      if ([...store.users.keys()].some((u) => u.toLowerCase() === username.toLowerCase())) throw new HttpError(409, 'that username is taken');
      const user: UserRecord = { username, passwordHash: await hashPassword(password), role: first ? 'admin' : 'user', createdAt: new Date().toISOString() };
      await store.commit({ op: 'user.add', user });
      event('info', `a new account was created${first ? ' (first account: admin)' : ''}`);
      sendJson(res, 201, issueSession(user));
    })

    .add('POST', '/api/auth/login', async (req, res) => {
      rateLimit(req);
      const { username = '', password = '' } = await readJson<{ username?: string; password?: string }>(req);
      const user = store.users.get(username);
      // Hash even for unknown users, so response time does not reveal which usernames exist.
      const ok = user ? await verifyPassword(password, user.passwordHash) : (await hashPassword(password), false);
      if (!user || !ok) {
        counters.failedLogins++;
        throw new HttpError(401, 'wrong username or password');
      }
      counters.logins++;
      sendJson(res, 200, issueSession(user));
    })

    .add('GET', '/api/auth/me', (req, res) => {
      const p = requireAuth(req);
      if (p.kind !== 'user') throw new HttpError(400, 'not a user session');
      sendJson(res, 200, publicUser(p.user));
    })

    // ------------------------------------------------------ cluster internal
    .add('POST', '/api/nodes/heartbeat', async (req, res) => {
      requireCluster(req);
      const hb = await readJson<Heartbeat>(req);
      if (!hb.id || !hb.url || !Array.isArray(hb.chunks)) throw new HttpError(400, 'id, url and chunks are required');
      let n = nodes.get(hb.id);
      if (!n) {
        n = { id: hb.id, url: hb.url, zone: hb.zone ?? 'default', lastSeen: 0, alive: false, chunks: new Set(), bytes: 0, pendingDeletes: new Set(), recent: new Map() };
        nodes.set(hb.id, n);
        event('info', `${hb.id} joined the cluster in zone ${n.zone}`);
      } else if (!n.alive) {
        event('info', `${hb.id} is back online`);
      }
      n.url = hb.url;
      n.zone = hb.zone ?? 'default';
      n.lastSeen = now();
      n.alive = true;
      n.chunks = new Set(hb.chunks);
      for (const [c, t] of n.recent) {
        if (n.chunks.has(c) || now() - t > deadAfterMs) n.recent.delete(c);
        else n.chunks.add(c);
      }
      n.bytes = hb.bytes;

      // Garbage collection: chunks no file references (deleted files, abandoned uploads).
      const deleteChunks = new Set(n.pendingDeletes);
      n.pendingDeletes.clear();
      const settled = now() - startedAt > deadAfterMs;
      for (const c of n.chunks) {
        if (settled && !refs.has(c) && !pendingChunks.has(c)) deleteChunks.add(c);
      }
      for (const c of deleteChunks) {
        n.chunks.delete(c);
        n.recent.delete(c);
      }
      const reply: HeartbeatReply = { deleteChunks: [...deleteChunks] };
      sendJson(res, 200, reply);
    })

    .add('GET', '/api/nodes', (req, res) => {
      requireAuth(req);
      sendJson(res, 200, [...nodes.values()].sort((a, b) => a.id.localeCompare(b.id, undefined, { numeric: true })).map(nodeStatus));
    })

    // Failure injection from the web UI: forwards to the node's admin endpoint.
    .add('POST', '/api/nodes/:id/fail', async (req, res, [id]) => {
      requireAdmin(req);
      const n = nodes.get(id!);
      if (!n) throw new HttpError(404, `node ${id} not found`);
      const { down } = await readJson<{ down?: boolean }>(req);
      const init = jsonInit('POST', { down: down ?? true });
      init.headers = { ...(init.headers as Record<string, string>), [CLUSTER_HEADER]: secret };
      const reply = await requestJson(`${n.url}/admin/fail`, init, 5000);
      event('warn', down === false ? `recovering ${n.id} (simulated)` : `simulating a crash of ${n.id}`);
      sendJson(res, 200, reply);
    })

    // ------------------------------------------------------------- writes
    // Placement: pick the replica set for a chunk, and sign a write grant for it.
    .add('POST', '/api/chunks/allocate', async (req, res) => {
      const p = requireAuth(req);
      const { chunkId } = await readJson<{ chunkId?: string }>(req);
      if (!chunkId || !CHUNK_ID_RE.test(chunkId)) throw new HttpError(400, 'chunkId must be a sha256 hex digest');
      const owner = ownerName(p);
      const grant = signGrant(secret, 'w', chunkId, pendingTtlMs);
      pending.set(`${owner}\0${chunkId}`, { at: now(), grant });
      pendingChunks.set(chunkId, now());

      const have = holders(chunkId);
      const target = Math.min(replication, aliveNodes().length);
      // Skip the transfer only if this owner already has the content. Skipping it for content
      // someone else uploaded would let anyone who knows a hash claim that data.
      const ownsIt = (ownerRefs.get(owner)?.get(chunkId) ?? 0) > 0;
      if (ownsIt && have.length > 0 && have.length >= target) {
        const reply: AllocateReply = { alreadyStored: true, nodes: have.map(ref), grant };
        return sendJson(res, 200, reply);
      }
      const order = currentRing().pick(chunkId, aliveNodes().length);
      const chosen = chooseReplicas(order, replication, zoneOf).map((id) => ref(nodes.get(id)!));
      if (chosen.length === 0) throw new HttpError(503, 'no storage nodes are alive');
      const reply: AllocateReply = { alreadyStored: false, nodes: chosen, grant };
      sendJson(res, 200, reply);
    })

    // Commit: the file becomes visible atomically, only after all its chunks are stored.
    .add('POST', '/api/files', async (req, res) => {
      const p = requireAuth(req);
      const owner = ownerName(p);
      const body = await readJson<{ name?: string; chunks?: CommitChunk[] }>(req);
      const name = String(body.name ?? '').trim().slice(0, 255);
      if (!name || /[\u0000-\u001f]/.test(name)) throw new HttpError(400, 'a valid file name is required');
      if (!Array.isArray(body.chunks)) throw new HttpError(400, 'chunks must be an array');
      const size = body.chunks.reduce((a, c) => a + (Number(c.size) || 0), 0);
      if (p.kind === 'user' && p.user.role !== 'admin' && quota !== null && usedBytes(owner) + size > quota) {
        throw new HttpError(413, `storage quota exceeded (${formatBytes(quota)} per account)`);
      }
      const owned = ownerRefs.get(owner);
      for (const c of body.chunks) {
        if (!CHUNK_ID_RE.test(c.id)) throw new HttpError(400, `bad chunk id ${c.id}`);
        if ((owned?.get(c.id) ?? 0) > 0) continue;
        const allocation = pending.get(`${owner}\0${c.id}`);
        if (!allocation || !c.receipt || !safeEqual(c.receipt, receiptFor(secret, c.id, allocation.grant))) {
          throw new HttpError(400, `chunk ${shortId(c.id)} has no valid upload receipt`);
        }
      }
      for (const c of body.chunks) {
        for (const nodeId of c.nodes ?? []) {
          const n = nodes.get(nodeId);
          if (n) markStored(n, c.id); // until a heartbeat confirms it
        }
        pending.delete(`${owner}\0${c.id}`);
      }
      const meta: FileMeta = {
        id: randomUUID(),
        name,
        size,
        mime: mimeFor(name),
        owner,
        chunks: body.chunks.map((c) => c.id),
        chunkSizes: body.chunks.map((c) => Number(c.size)),
        createdAt: new Date().toISOString(),
      };
      await store.commit({ op: 'file.add', file: meta });
      indexFile(meta, +1);
      for (const c of meta.chunks) pendingChunks.delete(c);
      counters.uploads++;
      event('info', `stored a ${formatBytes(size)} file as ${meta.chunks.length} chunk${meta.chunks.length === 1 ? '' : 's'}`);
      sendJson(res, 201, meta);
    })

    // -------------------------------------------------------------- files
    .add('GET', '/api/files', (req, res) => {
      const p = requireAuth(req);
      const list = [...store.files.values()]
        .filter((f) => isPrivileged(p) || f.owner === ownerName(p))
        .sort((a, b) => b.createdAt.localeCompare(a.createdAt))
        .map(summarize);
      sendJson(res, 200, list);
    })

    .add('GET', '/api/files/:id', (req, res, [id]) => {
      const f = accessibleFile(requireAuth(req), id!);
      const info: FileInfo = {
        ...f,
        locations: f.chunks.map((c) => ({
          id: c,
          // Shuffled so reads spread across replicas instead of hammering one node.
          nodes: shuffle(holders(c)).map(ref),
          grant: signGrant(secret, 'r', c, 3600_000),
        })),
      };
      sendJson(res, 200, info);
    })

    .add('DELETE', '/api/files/:id', async (req, res, [id]) => {
      const f = accessibleFile(requireAuth(req), id!);
      await store.commit({ op: 'file.del', id: f.id });
      for (const c of indexFile(f, -1)) {
        for (const n of nodes.values()) {
          if (n.chunks.has(c)) {
            n.pendingDeletes.add(c);
            n.chunks.delete(c);
          }
          n.recent.delete(c);
        }
      }
      event('info', `deleted a file; ${f.chunks.length} chunk reference(s) released for garbage collection`);
      sendJson(res, 200, { ok: true });
    })

    // A presigned download URL, usable for an hour without a session (for <img>, <video>, links).
    .add('GET', '/api/files/:id/link', (req, res, [id]) => {
      const f = accessibleFile(requireAuth(req), id!);
      const grant = signGrant(secret, 'dl', f.id, 3600_000);
      sendJson(res, 200, { url: `/api/download/${f.id}?grant=${encodeURIComponent(grant)}`, expiresInMs: 3600_000 });
    })

    .add('GET', '/api/files/:id/shares', (req, res, [id]) => {
      const f = accessibleFile(requireAuth(req), id!);
      const list = [...store.shares.values()].filter((s) => s.fileId === f.id && !expired(s)).map(shareInfo);
      sendJson(res, 200, list);
    })

    .add('POST', '/api/files/:id/shares', async (req, res, [id]) => {
      const f = accessibleFile(requireAuth(req), id!);
      const { expiresInHours } = await readJson<{ expiresInHours?: number | null }>(req);
      const hours = expiresInHours == null ? null : Number(expiresInHours);
      if (hours !== null && (!Number.isFinite(hours) || hours <= 0 || hours > 24 * 365)) throw new HttpError(400, 'expiresInHours must be between 0 and 8760');
      const share: ShareRecord = {
        token: randomToken(),
        fileId: f.id,
        createdAt: new Date().toISOString(),
        expiresAt: hours === null ? null : new Date(now() + hours * 3600_000).toISOString(),
        downloads: 0,
      };
      await store.commit({ op: 'share.add', share });
      sendJson(res, 201, shareInfo(share));
    })

    .add('DELETE', '/api/shares/:token', async (req, res, [token]) => {
      const p = requireAuth(req);
      const share = store.shares.get(token!);
      if (!share) throw new HttpError(404, 'share not found');
      accessibleFile(p, share.fileId);
      await store.commit({ op: 'share.del', token: share.token });
      sendJson(res, 200, { ok: true });
    })

    // -------------------------------------------------------------- stats
    .add('GET', '/api/stats', (req, res) => {
      requireAuth(req);
      const target = Math.min(replication, Math.max(aliveNodes().length, 1));
      let underReplicated = 0;
      let lost = 0;
      for (const c of refs.keys()) {
        const count = holders(c).length;
        if (count === 0) lost++;
        else if (count < target) underReplicated++;
      }
      const stats: ClusterStats = {
        config,
        nodes: [...nodes.values()].sort((a, b) => a.id.localeCompare(b.id, undefined, { numeric: true })).map(nodeStatus),
        files: store.files.size,
        users: store.users.size,
        logicalBytes: [...store.files.values()].reduce((a, f) => a + f.size, 0),
        storedBytes: aliveNodes().reduce((a, n) => a + n.bytes, 0),
        chunks: refs.size,
        underReplicated,
        lost,
        repairs: counters.repairs,
        uptimeMs: now() - startedAt,
        events: events.slice(-80).reverse(),
      };
      sendJson(res, 200, stats);
    })

    // ---- HTTP gateway, for browsers and clients that cannot reach storage nodes directly ----
    .add('POST', '/api/upload', async (req, res, _p, url) => {
      const p = requireAuth(req);
      if (p.kind !== 'user') throw new HttpError(400, 'uploads need a user session');
      const name = url.searchParams.get('name');
      if (!name) throw new HttpError(400, 'name query parameter is required');
      const declared = Number(req.headers['content-length'] ?? 0);
      if (p.user.role !== 'admin' && quota !== null && usedBytes(p.user.username) + declared > quota) {
        req.resume();
        throw new HttpError(413, `storage quota exceeded (${formatBytes(quota)} per account)`);
      }
      const client = new DfsClient(selfUrl, { token: signToken(secret, { sub: p.user.username }, 3600_000) });
      const meta = await client.upload(name, req);
      sendJson(res, 201, meta);
    })

    .add('GET', '/api/download/:id', async (req, res, [id], url) => {
      const grant = url.searchParams.get('grant');
      const f = grant && verifyGrant(secret, 'dl', id!, grant) ? store.files.get(id!) : accessibleFile(requireAuth(req), id!);
      if (!f) throw new HttpError(404, 'file not found');
      await streamFile(req, res, f, url.searchParams.has('inline'));
    })

    // ------------------------------------------------------- public shares
    .add('GET', '/api/public/shares/:token', (_req, res, [token]) => {
      const { share, file } = findShare(token!);
      const info: PublicShare = { name: file.name, size: file.size, mime: file.mime, owner: file.owner, createdAt: file.createdAt, expiresAt: share.expiresAt };
      sendJson(res, 200, info);
    })

    .add('GET', '/api/public/shares/:token/download', async (req, res, [token], url) => {
      const { share, file } = findShare(token!);
      const firstByte = !req.headers.range || /^bytes=0-/.test(req.headers.range);
      await streamFile(req, res, file, url.searchParams.has('inline'));
      if (firstByte && !url.searchParams.has('inline')) await store.commit({ op: 'share.hit', token: share.token });
    })

    // ------------------------------------------------------------ static UI
    .add('GET', '/', (_req, res) => serveFile(res, 'index.html', HTML_HEADERS))
    .add('GET', '/s/:token', (_req, res) => serveFile(res, 'share.html', HTML_HEADERS))
    .add('GET', '/assets/:file', (_req, res, [file]) => {
      const ext = file!.split('.').pop() ?? '';
      if (!/^[\w.-]+$/.test(file!) || !ASSET_TYPES[ext]) return sendJson(res, 404, { error: 'not found' });
      return serveFile(res, join('assets', file!), { 'content-type': ASSET_TYPES[ext]!, 'cache-control': 'no-cache', 'x-content-type-options': 'nosniff' });
    });

  const server = createServer(async (req, res) => {
    if (!(await router.handle(req, res))) sendJson(res, 404, { error: 'not found' });
  });
  await new Promise<void>((resolve) => server.listen(opts.port ?? 0, host, resolve));
  const port = (server.address() as AddressInfo).port;
  selfUrl = `http://${host === '0.0.0.0' ? '127.0.0.1' : host}:${port}`;
  systemClient = new DfsClient(selfUrl, { clusterSecret: secret });

  const repairTimer = setInterval(() => {
    repairPass().catch((err) => log('master', `repair pass failed: ${(err as Error).message}`));
    for (const [k, v] of pending) if (now() - v.at > pendingTtlMs) pending.delete(k);
    for (const [c, t] of pendingChunks) if (now() - t > pendingTtlMs) pendingChunks.delete(c);
    for (const [ip, a] of attempts) if (a.resetAt < now()) attempts.delete(ip);
  }, repairMs);

  log('master', `metadata server listening on ${opts.publicUrl ?? selfUrl} (replication ${replication}, chunk size ${formatBytes(config.chunkSize)})`);

  return {
    url: selfUrl,
    async close() {
      clearInterval(repairTimer);
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
      await store.close();
    },
  };
}
