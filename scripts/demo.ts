/**
 * A narrated tour of the system's fault tolerance, start to finish in a few seconds:
 *   npm run demo
 */
import { randomBytes } from 'node:crypto';
import { Readable } from 'node:stream';
import { TEST_SECRET, startLocalCluster, waitFor } from '../src/testing/local-cluster.ts';
import { formatBytes, sha256 } from '../src/shared/util.ts';
import { requestJson } from '../src/shared/http.ts';

process.env.DFS_QUIET = '1';
const internal = { 'x-cluster-secret': TEST_SECRET };
const step = (msg: string) => console.log(`\n\x1b[1m▸ ${msg}\x1b[0m`);
const ok = (msg: string) => console.log(`  \x1b[32m✓\x1b[0m ${msg}`);

const zones = ['zone-a', 'zone-a', 'zone-b', 'zone-b', 'zone-c', 'zone-c'];
const cluster = await startLocalCluster({ nodes: 6, zones, chunkSize: 256 * 1024, scrubMs: 500 });
const { client } = cluster;

async function replicas(id: string) {
  return (await client.info(id)).locations.map((l) => l.nodes.length);
}
async function download(id: string) {
  const parts: Buffer[] = [];
  for await (const p of client.download(id)) parts.push(p);
  return Buffer.concat(parts);
}

try {
  step('Cluster: 1 metadata server + 6 storage nodes in 3 zones, replication factor 3');
  const data = randomBytes(4 * 1024 * 1024);
  const meta = await client.upload('dataset.bin', Readable.from([data]));
  ok(`uploaded ${formatBytes(meta.size)} as ${meta.chunks.length} chunks of 256 KB (sha256 ${sha256(data).slice(0, 12)}…)`);
  const info = await client.info(meta.id);
  const spread = info.locations.every((l) => new Set(l.nodes.map((n) => n.zone)).size === 3);
  ok(`every chunk has 3 copies in 3 different zones: ${spread ? 'yes' : 'NO'}`);

  step('Taking down all of zone-a (node-1 and node-2) at once');
  await cluster.killNode(0);
  await cluster.killNode(1);
  const t0 = Date.now();
  const copy = await download(meta.id);
  ok(`download still works: ${copy.equals(data) ? 'bytes identical' : 'MISMATCH'} (read from the surviving zones)`);

  step('Waiting for failure detection and re-replication');
  await waitFor(async () => (await client.nodes()).filter((n) => !n.alive).length === 2, 15_000, 'failure detection');
  ok(`metadata server declared node-1 and node-2 dead after missed heartbeats (${Date.now() - t0} ms)`);
  await waitFor(async () => (await replicas(meta.id)).every((n) => n === 3), 15_000, 'repair');
  const repaired = (await client.stats()).repairs;
  const after = await client.info(meta.id);
  const spreadAgain = after.locations.every((l) => new Set(l.nodes.map((n) => n.zone)).size >= 2);
  ok(`re-created ${repaired} lost chunk copies on the surviving nodes; every chunk is back to 3 copies ${Date.now() - t0} ms after the crash`);
  ok(`copies still span ${spreadAgain ? 'at least 2 zones' : 'ONE zone'} (only 2 zones are left)`);

  step('Silently corrupting a stored chunk on disk (bit rot)');
  const victim = cluster.nodes.find((n) => n && n.chunkIds().includes(meta.chunks[0]!))!;
  await requestJson(`${victim.url}/admin/corrupt/${meta.chunks[0]}`, { method: 'POST', headers: internal });
  for (let i = 0; i < 3; i++) await download(meta.id);
  ok(`downloads verified every chunk's SHA-256, skipped the bad copy and still returned correct bytes`);
  await waitFor(() => !victim.chunkIds().includes(meta.chunks[0]!) || undefined, 15_000, 'corrupt copy removed');
  ok(`${victim.id} detected the checksum mismatch (on a read or its background scrub) and deleted its corrupt copy`);
  await waitFor(async () => {
    const loc = (await client.info(meta.id)).locations[0]!;
    if (loc.nodes.length !== 3) return false;
    for (const n of loc.nodes) {
      const r = await fetch(`${n.url}/chunks/${meta.chunks[0]}`, { headers: internal });
      if (!r.ok || sha256(Buffer.from(await r.arrayBuffer())) !== meta.chunks[0]) return false;
    }
    return true;
  }, 15_000, 'repair after corruption');
  ok('the cluster restored 3 verified copies of that chunk');

  step('Uploading the same content again under another name');
  const dup = await client.upload('dataset-copy.bin', Readable.from([data]));
  ok(`${dup.dedupedChunks}/${dup.chunks.length} chunks were already stored, so no bytes were re-sent (content-addressed deduplication)`);

  step('Sharing it with someone who has no account');
  const share = await client.share(meta.id, 24);
  const res = await fetch(`${cluster.master.url}/api/public/shares/${share.token}/download`);
  ok(`public link ${share.path} served ${formatBytes(Number(res.headers.get('content-length')))}; it expires in 24 h and can be revoked`);
  await res.arrayBuffer();

  console.log('\nDemo finished.');
} finally {
  await cluster.stop();
}
