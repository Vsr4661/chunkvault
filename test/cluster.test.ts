import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { join } from 'node:path';
import { Readable } from 'node:stream';
import { jsonInit, requestJson } from '../src/shared/http.ts';
import { HashRing } from '../src/shared/ring.ts';
import { sha256 } from '../src/shared/util.ts';
import { signGrant } from '../src/shared/auth.ts';
import { chooseReplicas } from '../src/master/placement.ts';
import { TEST_SECRET, startLocalCluster, waitFor } from '../src/testing/local-cluster.ts';
import type { DfsClient } from '../src/client/client.ts';

process.env.DFS_QUIET = '1';

const CHUNK = 64 * 1024;
const internal = { 'x-cluster-secret': TEST_SECRET };

async function readAll(client: DfsClient, id: string, range?: { start: number; end: number }): Promise<Buffer> {
  const parts: Buffer[] = [];
  for await (const p of client.download(id, range)) parts.push(p);
  return Buffer.concat(parts);
}

async function replicaCounts(client: DfsClient, id: string): Promise<number[]> {
  const info = await client.info(id);
  return info.locations.map((l) => l.nodes.length);
}

const upload = (client: DfsClient, name: string, data: Buffer) => client.upload(name, Readable.from([data]));

// ------------------------------------------------------------------ placement

test('hash ring spreads keys evenly and keeps placements stable when a node leaves', () => {
  const ids = ['a', 'b', 'c', 'd', 'e'];
  const ring = new HashRing(ids);
  const counts = new Map<string, number>();
  const keys = Array.from({ length: 5000 }, (_, i) => `chunk-${i}`);
  for (const k of keys) {
    const [first] = ring.pick(k, 3);
    counts.set(first!, (counts.get(first!) ?? 0) + 1);
    assert.equal(new Set(ring.pick(k, 3)).size, 3, 'replicas must be distinct nodes');
  }
  for (const c of counts.values()) assert.ok(c > 600 && c < 1400, `uneven spread: ${[...counts.values()]}`);

  const smaller = new HashRing(['a', 'b', 'c', 'd']);
  const moved = keys.filter((k) => ring.pick(k, 1)[0] !== 'e' && ring.pick(k, 1)[0] !== smaller.pick(k, 1)[0]);
  assert.equal(moved.length, 0, 'only keys owned by the removed node should move');
});

test('replica choice prefers distinct zones, then falls back to ring order', () => {
  const zone = (id: string) => ({ a: 'z1', b: 'z1', c: 'z2', d: 'z2', e: 'z3' })[id]!;
  assert.deepEqual(chooseReplicas(['a', 'b', 'c', 'd', 'e'], 3, zone), ['a', 'c', 'e']);
  assert.deepEqual(chooseReplicas(['a', 'b', 'c'], 3, zone), ['a', 'c', 'b']);
  assert.deepEqual(chooseReplicas(['a', 'b', 'c', 'd', 'e'], 1, zone, ['a', 'c']), ['e'], 'repair picks the missing zone');
});

test('a cluster spread over 3 zones keeps every chunk in 3 different zones', async () => {
  const c = await startLocalCluster({ nodes: 6, zones: ['z1', 'z1', 'z2', 'z2', 'z3', 'z3'] });
  try {
    const meta = await upload(c.client, 'zones.bin', randomBytes(CHUNK * 10));
    for (const loc of (await c.client.info(meta.id)).locations) {
      assert.equal(new Set(loc.nodes.map((n) => n.zone)).size, 3, `chunk ${loc.id} is not spread across zones`);
    }
  } finally {
    await c.stop();
  }
});

// ----------------------------------------------------------- storage basics

test('upload splits into chunks, replicates 3x, and downloads byte-for-byte', async () => {
  const c = await startLocalCluster({ nodes: 4 });
  try {
    const data = randomBytes(CHUNK * 5 + 1234);
    const meta = await upload(c.client, 'photo.jpg', data);
    assert.equal(meta.chunks.length, 6);
    assert.equal(meta.size, data.length);
    assert.equal(meta.mime, 'image/jpeg');
    assert.deepEqual(await replicaCounts(c.client, meta.id), [3, 3, 3, 3, 3, 3]);
    assert.ok((await readAll(c.client, meta.id)).equals(data));
  } finally {
    await c.stop();
  }
});

test('byte-range reads fetch only the overlapping chunks and return exact bytes', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const data = randomBytes(CHUNK * 4 + 99);
    const meta = await upload(c.client, 'video.mp4', data);
    for (const [start, end] of [[0, 0], [10, 20], [CHUNK - 5, CHUNK + 5], [CHUNK * 2, CHUNK * 3 - 1], [data.length - 50, data.length - 1]] as const) {
      assert.ok((await readAll(c.client, meta.id, { start, end })).equals(data.subarray(start, end + 1)), `range ${start}-${end}`);
    }
    // And through the HTTP gateway, as a browser <video> element would ask.
    const { url } = await c.client.api<{ url: string }>(`/files/${meta.id}/link`);
    const res = await fetch(`${c.master.url}${url}`, { headers: { range: `bytes=${CHUNK - 3}-${CHUNK + 2}` } });
    assert.equal(res.status, 206);
    assert.equal(res.headers.get('content-range'), `bytes ${CHUNK - 3}-${CHUNK + 2}/${data.length}`);
    assert.ok(Buffer.from(await res.arrayBuffer()).equals(data.subarray(CHUNK - 3, CHUNK + 3)));
    const bad = await fetch(`${c.master.url}${url}`, { headers: { range: `bytes=${data.length + 5}-` } });
    assert.equal(bad.status, 416);
  } finally {
    await c.stop();
  }
});

test('empty files are stored and returned', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const meta = await upload(c.client, 'empty.txt', Buffer.alloc(0));
    assert.equal(meta.size, 0);
    assert.equal((await readAll(c.client, meta.id)).length, 0);
  } finally {
    await c.stop();
  }
});

// ----------------------------------------------------------- fault tolerance

test('reads survive dead nodes, and the cluster re-replicates back to 3 copies', async () => {
  const c = await startLocalCluster({ nodes: 5 });
  try {
    const data = randomBytes(CHUNK * 8);
    const meta = await upload(c.client, 'big.bin', data);
    await c.killNode(0);
    await c.killNode(1);
    // Two of five nodes are gone; every chunk still has at least one copy left.
    assert.ok((await readAll(c.client, meta.id)).equals(data));
    await waitFor(async () => (await c.client.nodes()).filter((n) => !n.alive).length === 2, 5000, 'failure detection');
    await waitFor(async () => (await replicaCounts(c.client, meta.id)).every((n) => n === 3), 10_000, 'repair to 3 replicas');
    const dead = new Set(['node-1', 'node-2']);
    for (const loc of (await c.client.info(meta.id)).locations) {
      assert.ok(loc.nodes.every((n) => !dead.has(n.id)), 'replicas must be on surviving nodes');
      for (const n of loc.nodes) assert.ok(c.nodes.find((x) => x?.id === n.id)!.chunkIds().includes(loc.id), `${n.id} must really hold ${loc.id}`);
    }
    assert.equal((await c.client.list())[0]!.health, 'healthy');
  } finally {
    await c.stop();
  }
});

test('a corrupt replica is detected by checksum, never served, removed and repaired', async () => {
  const c = await startLocalCluster({ nodes: 4 });
  try {
    const data = randomBytes(CHUNK * 2);
    const meta = await upload(c.client, 'doc.bin', data);
    const chunkId = meta.chunks[0]!;
    const victim = c.nodes.find((n) => n!.chunkIds().includes(chunkId))!;
    await requestJson(`${victim.url}/admin/corrupt/${chunkId}`, { method: 'POST', headers: internal });

    for (let i = 0; i < 5; i++) assert.ok((await readAll(c.client, meta.id)).equals(data));
    const res = await fetch(`${victim.url}/chunks/${chunkId}`, { headers: internal });
    assert.ok([404, 500].includes(res.status), `bad copy must never be served, got ${res.status}`);
    assert.ok(!victim.chunkIds().includes(chunkId));
    await waitFor(async () => {
      const loc = (await c.client.info(meta.id)).locations[0]!;
      if (loc.nodes.length !== 3) return false;
      for (const n of loc.nodes) {
        const r = await fetch(`${n.url}/chunks/${chunkId}`, { headers: internal });
        if (!r.ok || sha256(Buffer.from(await r.arrayBuffer())) !== chunkId) return false;
      }
      return true;
    }, 10_000, '3 verified copies after repair');
  } finally {
    await c.stop();
  }
});

test('surplus replicas are trimmed when a dead node comes back', async () => {
  const c = await startLocalCluster({ nodes: 4 });
  try {
    const meta = await upload(c.client, 'x.bin', randomBytes(CHUNK * 4));
    const holder = c.nodes.findIndex((n) => n!.chunkIds().length > 0);
    await c.killNode(holder);
    await waitFor(async () => (await c.client.nodes()).some((n) => !n.alive), 5000, 'failure detection');
    await waitFor(async () => (await replicaCounts(c.client, meta.id)).every((n) => n === 3), 10_000, 'repair');
    await c.restartNode(holder);
    await waitFor(() => c.nodes.reduce((a, n) => a + n!.chunkIds().length, 0) === meta.chunks.length * 3, 10_000, 'trim to exactly 3 copies');
  } finally {
    await c.stop();
  }
});

// ------------------------------------------------------- dedupe & cleanup

test('identical content is stored once; re-uploading it by the same user sends no bytes', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const data = randomBytes(CHUNK * 3);
    const first = await upload(c.client, 'a.bin', data);
    const second = await upload(c.client, 'copy-of-a.bin', data);
    assert.equal(first.uploadedChunks, 3);
    assert.equal(second.uploadedChunks, 0);
    assert.equal(second.dedupedChunks, 3);
    assert.equal((await c.client.stats()).chunks, 3);
  } finally {
    await c.stop();
  }
});

test('knowing a chunk hash is not enough to claim it (proof of upload required)', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const secretData = randomBytes(CHUNK);
    const meta = await upload(c.client, 'admin-secret.bin', secretData);
    const mallory = await c.newUser('mallory');
    // Mallory learned the hash somehow and tries to commit a file pointing at it.
    await mallory.api('/chunks/allocate', jsonInit('POST', { chunkId: meta.chunks[0] }));
    await assert.rejects(
      mallory.api('/files', jsonInit('POST', { name: 'stolen.bin', chunks: [{ id: meta.chunks[0], size: CHUNK, nodes: [] }] })),
      /no valid upload receipt/,
    );
    // A different user who really has the same bytes must upload them, but storage is still shared.
    const bob = await c.newUser('bob');
    const copy = await upload(bob, 'same.bin', secretData);
    assert.equal(copy.uploadedChunks, 1, 'bytes must be sent to prove possession');
    assert.equal((await c.client.stats()).chunks, 1, 'but stored only once');
  } finally {
    await c.stop();
  }
});

test('deleting a file garbage-collects its chunks from every node', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const keep = await upload(c.client, 'keep.bin', randomBytes(CHUNK));
    const gone = await upload(c.client, 'gone.bin', randomBytes(CHUNK * 2));
    await c.client.remove(gone.id);
    await waitFor(() => c.nodes.every((n) => gone.chunks.every((id) => !n!.chunkIds().includes(id))), 5000, 'garbage collection');
    for (const n of c.nodes) assert.ok(n!.chunkIds().includes(keep.chunks[0]!), 'unrelated chunks must survive GC');
  } finally {
    await c.stop();
  }
});

// ------------------------------------------------------------ durability

test('metadata survives a master restart and chunk locations are rebuilt from heartbeats', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const data = randomBytes(CHUNK * 3);
    const meta = await upload(c.client, 'persist.bin', data);
    const share = await c.client.share(meta.id);
    await c.restartMaster();
    await waitFor(async () => (await replicaCounts(c.client, meta.id)).every((n) => n === 3), 5000, 'locations rebuilt');
    assert.ok((await readAll(c.client, meta.id)).equals(data), 'session tokens stay valid across restarts');
    const pub = await fetch(`${c.master.url}/api/public/shares/${share.token}`);
    assert.equal(pub.status, 200, 'share links survive restarts');
  } finally {
    await c.stop();
  }
});

test('the operation log is compacted into a snapshot and replays correctly', async () => {
  const c = await startLocalCluster({ nodes: 3, compactEvery: 5 });
  try {
    const files = [];
    for (let i = 0; i < 7; i++) files.push(await upload(c.client, `f${i}.bin`, randomBytes(100 + i)));
    await c.client.remove(files[0]!.id);
    const snapshot = JSON.parse(await readFile(join(c.dir, 'master', 'snapshot.json'), 'utf8'));
    assert.ok(snapshot.seq >= 5, 'a snapshot must have been written');
    await c.restartMaster();
    const names = (await c.client.list()).map((f) => f.name).sort();
    assert.deepEqual(names, ['f1.bin', 'f2.bin', 'f3.bin', 'f4.bin', 'f5.bin', 'f6.bin']);
  } finally {
    await c.stop();
  }
});

// -------------------------------------------------------- accounts & access

test('the API requires sign-in, and users only see their own files', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const anon = await fetch(`${c.master.url}/api/files`);
    assert.equal(anon.status, 401);
    const alice = await c.newUser('alice');
    const bob = await c.newUser('bob');
    const a = await upload(alice, 'alice.txt', Buffer.from('hello from alice'));
    assert.equal(a.owner, 'alice');
    assert.deepEqual((await bob.list()).map((f) => f.name), []);
    await assert.rejects(bob.info(a.id), /404/);
    await assert.rejects(bob.remove(a.id), /404/);
    assert.ok((await c.client.list()).some((f) => f.id === a.id), 'the admin sees every file');
    await assert.rejects(alice.api('/nodes/node-1/fail', jsonInit('POST', { down: true })), /403/);
  } finally {
    await c.stop();
  }
});

test('accounts: validation, duplicate names, wrong passwords, first user is admin', async () => {
  const c = await startLocalCluster({ nodes: 1, replication: 1 });
  try {
    assert.equal((await c.client.me()).role, 'admin');
    const u = await c.newUser('carol');
    assert.equal((await u.me()).role, 'user');
    await assert.rejects(c.newUser('Carol'), /taken/);
    await assert.rejects(c.newUser('x'), /3-32/);
    await assert.rejects(c.newUser('dave', 'short'), /8 characters/);
    await assert.rejects(c.client.login('carol', 'wrong-password'), /401/);
    const again = await c.client.login('carol', 'user-password');
    assert.equal(again.user.username, 'carol');
  } finally {
    await c.stop();
  }
});

test('storage quotas are enforced per user', async () => {
  const c = await startLocalCluster({ nodes: 3, userQuotaBytes: CHUNK * 2 });
  try {
    const u = await c.newUser('erin');
    await upload(u, 'one.bin', randomBytes(CHUNK));
    await assert.rejects(upload(u, 'two.bin', randomBytes(CHUNK * 2)), /quota/);
    await upload(c.client, 'admin-big.bin', randomBytes(CHUNK * 3)); // admins are unlimited
  } finally {
    await c.stop();
  }
});

test('share links: public download, expiry, revocation and download counts', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const data = randomBytes(CHUNK + 10);
    const meta = await upload(c.client, 'report.pdf', data);
    const share = await c.client.share(meta.id);
    const info = await (await fetch(`${c.master.url}/api/public/shares/${share.token}`)).json();
    assert.equal(info.name, 'report.pdf');
    const dl = await fetch(`${c.master.url}/api/public/shares/${share.token}/download`);
    assert.ok(Buffer.from(await dl.arrayBuffer()).equals(data));
    assert.equal((await c.client.shares(meta.id))[0]!.downloads, 1);
    const page = await fetch(`${c.master.url}${share.path}`);
    assert.match(await page.text(), /<html/);

    await c.client.revokeShare(share.token);
    assert.equal((await fetch(`${c.master.url}/api/public/shares/${share.token}`)).status, 404);

    const brief = await c.client.share(meta.id, 0.0000001); // expires in well under a second
    await new Promise((r) => setTimeout(r, 50));
    assert.equal((await fetch(`${c.master.url}/api/public/shares/${brief.token}`)).status, 410);
  } finally {
    await c.stop();
  }
});

test('storage nodes enforce signed grants and reject tampered data', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const meta = await upload(c.client, 'g.bin', randomBytes(CHUNK));
    const id = meta.chunks[0]!;
    const node = c.nodes.find((n) => n!.chunkIds().includes(id))!;
    assert.equal((await fetch(`${node.url}/chunks/${id}`)).status, 403, 'no grant');
    assert.equal((await fetch(`${node.url}/chunks/${id}?grant=123.forged`)).status, 403, 'forged grant');
    const otherChunk = sha256('another chunk');
    assert.equal((await fetch(`${node.url}/chunks/${id}?grant=${signGrant(TEST_SECRET, 'r', otherChunk, 60_000)}`)).status, 403, 'grant for another chunk');
    assert.equal((await fetch(`${node.url}/chunks/${id}?grant=${signGrant(TEST_SECRET, 'r', id, -1)}`)).status, 403, 'expired grant');
    assert.equal((await fetch(`${node.url}/chunks/${id}?grant=${signGrant(TEST_SECRET, 'r', id, 60_000)}`)).status, 200);
    assert.equal((await fetch(`${node.url}/chunks/${id}`, { method: 'DELETE' })).status, 403, 'deletes are internal only');
    assert.equal((await fetch(`${node.url}/admin/fail`, { method: 'POST' })).status, 403, 'admin is internal only');

    const hello = sha256('hello');
    const tampered = await fetch(`${node.url}/chunks/${hello}`, {
      method: 'PUT',
      body: 'tampered',
      headers: { 'x-dfs-grant': signGrant(TEST_SECRET, 'w', hello, 60_000) },
    });
    assert.equal(tampered.status, 400, 'bytes must match the chunk id');
    const unsignedHeartbeat = await fetch(`${c.master.url}/api/nodes/heartbeat`, jsonInit('POST', { id: 'evil', url: 'http://x', chunks: [] }));
    assert.equal(unsignedHeartbeat.status, 401, 'only cluster members may heartbeat');
  } finally {
    await c.stop();
  }
});

test('the HTTP gateway uploads and downloads for clients that cannot reach nodes', async () => {
  const c = await startLocalCluster({ nodes: 3 });
  try {
    const data = randomBytes(CHUNK * 2 + 7);
    const auth = { authorization: `Bearer ${c.client.token}` };
    const up = await fetch(`${c.master.url}/api/upload?name=web.bin`, { method: 'POST', body: data, headers: auth });
    assert.equal(up.status, 201);
    const meta = (await up.json()) as { id: string };
    const down = await fetch(`${c.master.url}/api/download/${meta.id}`, { headers: auth });
    assert.equal(sha256(Buffer.from(await down.arrayBuffer())), sha256(data));
    assert.equal((await fetch(`${c.master.url}/api/download/${meta.id}`)).status, 401, 'downloads need a session or a signed link');
    const metrics = await (await fetch(`${c.master.url}/metrics`)).text();
    assert.match(metrics, /dfs_uploads_total 1/);
    assert.match(metrics, /dfs_nodes_alive 3/);
  } finally {
    await c.stop();
  }
});
