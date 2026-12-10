import { startMaster } from './server.ts';

const env = process.env;
const num = (v: string | undefined) => (v ? Number(v) : undefined);

if (!env.DFS_SECRET) {
  console.error('DFS_SECRET is not set. The metadata server and every storage node must share the same secret.');
  console.error('Start a whole local cluster with `npm run cluster`, which generates one for you.');
  process.exit(1);
}

const master = await startMaster({
  secret: env.DFS_SECRET,
  port: Number(env.PORT ?? 4000),
  host: env.HOST ?? '127.0.0.1',
  publicUrl: env.PUBLIC_URL,
  dataDir: env.DATA_DIR ?? 'data/master',
  replication: num(env.REPLICATION),
  chunkSize: num(env.CHUNK_SIZE),
  writeQuorum: num(env.WRITE_QUORUM),
  deadAfterMs: num(env.DEAD_AFTER_MS),
  repairMs: num(env.REPAIR_MS),
  allowSignup: env.ALLOW_SIGNUP ? env.ALLOW_SIGNUP !== 'false' : undefined,
  userQuotaBytes: env.USER_QUOTA_MB === undefined ? undefined : env.USER_QUOTA_MB === '0' ? null : Number(env.USER_QUOTA_MB) * 1024 * 1024,
});

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, async () => {
    await master.close();
    process.exit(0);
  });
}
