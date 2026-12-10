import { startStorageNode } from './server.ts';

const env = process.env;
const id = env.NODE_ID ?? `node-${env.PORT ?? '5001'}`;

if (!env.DFS_SECRET) {
  console.error('DFS_SECRET is not set. Every node and the metadata server must share the same secret.');
  console.error('Start a whole local cluster with `npm run cluster`, which generates one for you.');
  process.exit(1);
}

const node = await startStorageNode({
  id,
  secret: env.DFS_SECRET,
  zone: env.ZONE,
  port: Number(env.PORT ?? 5001),
  host: env.HOST ?? '127.0.0.1',
  publicUrl: env.PUBLIC_URL,
  dataDir: env.DATA_DIR ?? `data/${id}`,
  masterUrl: env.MASTER_URL ?? 'http://127.0.0.1:4000',
  heartbeatMs: env.HEARTBEAT_MS ? Number(env.HEARTBEAT_MS) : undefined,
  scrubMs: env.SCRUB_MS ? Number(env.SCRUB_MS) : undefined,
});

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, async () => {
    await node.close();
    process.exit(0);
  });
}
