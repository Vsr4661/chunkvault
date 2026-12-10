import { open, readFile, rename, writeFile } from 'node:fs/promises';
import type { FileHandle } from 'node:fs/promises';
import { join } from 'node:path';
import type { FileMeta, Role } from '../shared/types.ts';
import { mimeFor } from '../shared/mime.ts';
import { log } from '../shared/util.ts';

export interface UserRecord {
  username: string;
  passwordHash: string;
  role: Role;
  createdAt: string;
}

export interface ShareRecord {
  token: string;
  fileId: string;
  createdAt: string;
  expiresAt: string | null;
  downloads: number;
}

export type Op =
  | { op: 'user.add'; user: UserRecord }
  | { op: 'file.add'; file: FileMeta }
  | { op: 'file.del'; id: string }
  | { op: 'share.add'; share: ShareRecord }
  | { op: 'share.del'; token: string }
  | { op: 'share.hit'; token: string };

interface Snapshot {
  seq: number;
  users: UserRecord[];
  files: FileMeta[];
  shares: ShareRecord[];
}

/**
 * Durable metadata, kept the way GFS keeps its namespace: an append-only
 * operation log plus periodic snapshots ("checkpoints").
 *
 * Every change is appended to `oplog.jsonl` and fsync'd before it is
 * acknowledged, so a crash never loses an acknowledged write. Writing one
 * line per change is O(1), unlike rewriting the whole state each time.
 * When the log grows past `compactEvery` entries, the state is written to
 * `snapshot.json` and the log is truncated. Each entry carries a sequence
 * number, so entries already in a snapshot are skipped on replay even if a
 * crash hit between writing the snapshot and truncating the log.
 */
export class MetadataStore {
  readonly users = new Map<string, UserRecord>();
  readonly files = new Map<string, FileMeta>();
  readonly shares = new Map<string, ShareRecord>();

  private seq = 0;
  private logEntries = 0;
  private handle!: FileHandle;
  private queue: Promise<void> = Promise.resolve();
  private readonly dir: string;
  private readonly compactEvery: number;

  private constructor(dir: string, compactEvery: number) {
    this.dir = dir;
    this.compactEvery = compactEvery;
  }

  private get logPath() {
    return join(this.dir, 'oplog.jsonl');
  }
  private get snapshotPath() {
    return join(this.dir, 'snapshot.json');
  }

  static async open(dir: string, compactEvery = 1000): Promise<MetadataStore> {
    const store = new MetadataStore(dir, compactEvery);
    await store.load();
    store.handle = await open(store.logPath, 'a');
    return store;
  }

  private async load(): Promise<void> {
    let snapshotSeq = 0;
    const snapshot = await readJsonFile<Snapshot>(this.snapshotPath);
    if (snapshot) {
      snapshotSeq = snapshot.seq;
      this.seq = snapshot.seq;
      for (const u of snapshot.users) this.users.set(u.username, u);
      for (const f of snapshot.files) this.files.set(f.id, f);
      for (const s of snapshot.shares) this.shares.set(s.token, s);
    } else {
      // Data written by the first version of this project: one meta.json, no owners.
      const legacy = await readJsonFile<{ files: FileMeta[] }>(join(this.dir, 'meta.json'));
      for (const f of legacy?.files ?? []) this.files.set(f.id, { ...f, owner: f.owner ?? '', mime: f.mime ?? mimeFor(f.name) });
    }

    let text = '';
    try {
      text = await readFile(this.logPath, 'utf8');
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code !== 'ENOENT') throw err;
    }
    const lines = text.split('\n').filter(Boolean);
    lines.forEach((line, i) => {
      let entry: Op & { seq: number };
      try {
        entry = JSON.parse(line);
      } catch {
        // Only the final line can be torn by a crash mid-write; anything else is real corruption.
        if (i === lines.length - 1) return log('master', 'ignoring a torn final entry in the operation log');
        throw new Error(`operation log is corrupt at line ${i + 1}`);
      }
      this.logEntries++;
      if (entry.seq <= snapshotSeq) return;
      this.apply(entry);
      this.seq = entry.seq;
    });
  }

  private apply(op: Op): void {
    switch (op.op) {
      case 'user.add':
        this.users.set(op.user.username, op.user);
        break;
      case 'file.add':
        this.files.set(op.file.id, op.file);
        break;
      case 'file.del':
        this.files.delete(op.id);
        for (const [t, s] of this.shares) if (s.fileId === op.id) this.shares.delete(t);
        break;
      case 'share.add':
        this.shares.set(op.share.token, op.share);
        break;
      case 'share.del':
        this.shares.delete(op.token);
        break;
      case 'share.hit': {
        const s = this.shares.get(op.token);
        if (s) s.downloads++;
        break;
      }
    }
  }

  /** Applies a change and makes it durable. Resolves once it is on disk. */
  commit(op: Op): Promise<void> {
    this.apply(op);
    const entry = JSON.stringify({ ...op, seq: ++this.seq }) + '\n';
    const done = this.queue.then(async () => {
      await this.handle.appendFile(entry);
      await this.handle.datasync();
      if (++this.logEntries >= this.compactEvery) await this.compact();
    });
    this.queue = done.catch(() => {});
    return done;
  }

  get logLength(): number {
    return this.logEntries;
  }

  private async compact(): Promise<void> {
    const snapshot: Snapshot = {
      seq: this.seq,
      users: [...this.users.values()],
      files: [...this.files.values()],
      shares: [...this.shares.values()],
    };
    const tmp = `${this.snapshotPath}.tmp`;
    await writeFile(tmp, JSON.stringify(snapshot));
    const fh = await open(tmp, 'r');
    await fh.sync();
    await fh.close();
    await rename(tmp, this.snapshotPath);
    await this.handle.close();
    this.handle = await open(this.logPath, 'w');
    this.logEntries = 0;
  }

  async close(): Promise<void> {
    await this.queue;
    await this.handle.close();
  }
}

async function readJsonFile<T>(path: string): Promise<T | null> {
  try {
    return JSON.parse(await readFile(path, 'utf8')) as T;
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
    throw err;
  }
}
