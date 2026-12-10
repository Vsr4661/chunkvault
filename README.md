# ChunkVault

**A distributed file store in the style of Google File System and HDFS, written in zero-dependency TypeScript.**

Files are split into content-addressed chunks. Each chunk is replicated to 3 storage nodes in different failure zones. When a node dies, the cluster notices within seconds and re-creates the lost copies on its own. Every read is checked against a SHA-256, so silent disk corruption is caught and repaired. It comes with accounts, quotas, share links, a web dashboard, a CLI and Prometheus metrics.

**Live demo: [chunkvault.onrender.com](https://chunkvault.onrender.com)**: create an account, upload a file, preview it, share it, and watch its chunks spread across the nodes in the Cluster tab. (The crash and recover buttons are for the admin only.)

> The demo runs on Render's free plan. It sleeps after 15 minutes without visitors, so the first visit can take up to a minute. Uploaded files are wiped whenever it sleeps or redeploys, so don't store anything important there.

[![CI](https://github.com/Vsr4661/chunkvault/actions/workflows/ci.yml/badge.svg)](https://github.com/Vsr4661/chunkvault/actions/workflows/ci.yml)
![Node](https://img.shields.io/badge/node-%E2%89%A523.6-339933) ![Dependencies](https://img.shields.io/badge/runtime%20deps-0-blue) ![License](https://img.shields.io/badge/license-MIT-green)

![ChunkVault file list](docs/screenshots/files.png)

## Screenshots

| | |
|---|---|
| **File details:** the preview, share links and the file's replication health | **Chunk map:** every chunk of a 14 MB file has 3 copies, one in each zone |
| ![File details with preview](docs/screenshots/file-details.png) | ![Chunk-to-node map](docs/screenshots/chunk-map.png) |
| **Public share page:** anyone with the link can view and download, no account needed | **Light theme:** the theme follows the OS setting |
| ![Public share page](docs/screenshots/share-page.png) | ![Light theme](docs/screenshots/files-light.png) |

**Cluster view after a crash.** node-2 was crashed with *Simulate crash*. The metadata server marked it dead after 6 s of missed heartbeats and re-created its 15 chunk copies on the surviving nodes, so all 37 chunks are back to 3 copies.

![Cluster view with a dead node](docs/screenshots/cluster.png)

```
npm install
npm start
open http://localhost:4000
```

The first account you create becomes the admin.

---

## Contents

- [Screenshots](#screenshots)
- [Features](#features)
- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [Web dashboard](#web-dashboard)
- [CLI](#cli)
- [Deploying](#deploying)
- [Configuration](#configuration)
- [HTTP API](#http-api)
- [Security model](#security-model)
- [Testing](#testing)
- [Project layout](#project-layout)
- [Design trade-offs and limits](#design-trade-offs-and-limits)
- [Roadmap](#roadmap)

## Features

**Distributed storage core**
- **Chunking.** Files are split into 1 MB chunks. Each chunk's id is the SHA-256 of its bytes, so the same content is never stored twice.
- **Replication.** There are 3 copies of every chunk by default. A write succeeds once a quorum of 2 copies is on disk.
- **Pipelined writes.** The client sends each chunk once, and the storage nodes forward it down a chain, like HDFS. Uploads run 4 chunks in parallel.
- **Placement.** A consistent hash ring with 64 virtual nodes per server decides where chunks go. Placement is **zone-aware**: the copies of a chunk land in different zones whenever the cluster has enough zones, so losing a whole rack or availability zone loses no data.
- **Failure detection.** Storage nodes send a heartbeat every 2 s. A node that misses heartbeats for 6 s is marked dead.
- **Self-healing.** A repair loop re-replicates under-replicated chunks from surviving copies. When a dead node comes back, the extra copies it brings are trimmed.
- **End-to-end integrity.** Every chunk is verified against its hash on every read, and a background scrubber re-checks the whole disk. A corrupt copy is deleted and re-replicated from a good one.
- **Deduplication and garbage collection.** Chunks are reference-counted. When the last file using a chunk is deleted, the nodes are told to delete it on their next heartbeat.
- **Durable metadata.** All metadata goes through an append-only, fsync'd operation log, which is compacted into snapshots. A restarted metadata server replays the log and rebuilds chunk locations from heartbeats.
- **Range reads.** HTTP byte ranges (`206 Partial Content`) fetch only the chunks they overlap, so video seeking works.

**Product features**
- **Accounts.** Passwords are hashed with scrypt, and sessions use HMAC-signed tokens. The first user is the admin. Users only see their own files; the admin sees everything.
- **Quotas.** Each non-admin user gets 1 GiB by default.
- **Share links.** Public links can expire after 1 hour, 24 hours, 7 days or never. They can be revoked, and they count downloads. Each link opens a preview page.
- **Web dashboard.** Drag-and-drop uploads with progress bars, search and sort. Previews for images, video, audio, PDF and text. A live chunk-to-node map for every file. A cluster view grouped by zone, with "simulate crash" buttons and an event log. Light and dark themes follow the OS setting.
- **CLI.** Commands for upload, download, list, delete, share and status. Downloads verify every chunk's checksum.
- **Ops.** Prometheus metrics at `/metrics` and a `/healthz` endpoint. Docker, docker-compose, a Render blueprint and GitHub Actions CI are included.

## How it works

```
                        ┌──────────────────────────────────────────┐
   browser / CLI ──────▶│            Metadata server               │
        │   ▲           │  users · files → chunk ids · shares      │
        │   │           │  op log + snapshots (durable)            │
        │   │           │  chunk → nodes map (rebuilt from         │
        │   │           │  heartbeats) · repair loop · GC          │
        │   │           └───────▲──────────────────────────┬───────┘
        │   │      heartbeats   │ (chunk lists, every 2 s) │ signed grants,
        │   │                   │                          │ delete orders
        ▼   │           ┌───────┴──────┐ ┌────────────┐ ┌──┴─────────┐
   chunk bytes ────────▶│ node-1       │▶│ node-2     │▶│ node-3     │  write pipeline
   (direct, with grant) │ zone-a       │ │ zone-b     │ │ zone-c     │
                        └──────────────┘ └────────────┘ └────────────┘
```

The metadata server never stores file bytes. It answers *"where should this chunk go?"* and *"where does this chunk live?"*, and the data itself moves directly between clients and storage nodes. The exception is the HTTP gateway: browsers and clients that can't reach the nodes stream through it.

### Upload

1. The client splits the file into chunks and hashes each one.
2. For each chunk it asks the metadata server to `allocate`. The server either says this user already stores that chunk (dedupe), or picks 3 nodes in different zones and returns a short-lived **write grant**.
3. The client sends the chunk to the first node. That node verifies the hash, writes it with `fsync` and an atomic rename, and forwards it to the next node, and so on down the chain. The first node returns an **upload receipt**.
4. The client commits the file: name, chunk list and receipts. The metadata server checks every receipt and the user's quota, then appends `file.add` to its op log.

### Download

The client asks for the file's chunk locations, which come with **read grants**. It then fetches chunks straight from the nodes, several at a time, and verifies each hash. If a copy is missing or corrupt, it moves on to the next copy.

### Failure and repair

```
t=0s   node-2 crashes
t≈6s   missed heartbeats → node-2 marked DEAD
t≈6s   repair loop: chunks with < 3 live copies are copied from a survivor to a new node
         (zone-aware, batched so a big failure doesn't swamp the network)
later  node-2 comes back → its extra copies are trimmed back to 3
```

The demo (`npm run demo`) takes down a **whole zone**, keeps serving reads, repairs every chunk and fixes a corrupted copy. It finishes in a few seconds.

## Quick start

Requires **Node.js 23.6 or newer**. Node runs the TypeScript directly, so there is no build step. There are no runtime dependencies; `npm install` only fetches TypeScript for type-checking.

```bash
npm install
npm start                          # metadata server + 4 storage nodes in 2 zones
npm start -- --nodes 6 --zones 3   # bigger cluster
npm run demo                       # narrated failure-and-recovery tour
npm test                           # 20 integration tests
```

Every node runs as its own OS process, so you can crash one for real:

```bash
kill -9 <pid>      # the pids are printed at startup
```

## Web dashboard

Open `http://localhost:4000` and create an account.

- **Files.** Drag files anywhere on the page to upload them. Click a file to preview it, create or revoke share links, and see which node holds each chunk.
- **Cluster.** Nodes are grouped by zone, with storage usage and chunk health. Admins can click **Simulate crash** on a node and watch the replica counts drop and recover. The event log shows each step.

## CLI

```bash
npm run dfs -- register alice          # prompts for a password; the session is saved
npm run dfs -- login alice
npm run dfs -- upload ./video.mp4
npm run dfs -- ls
npm run dfs -- download video.mp4 ./copy.mp4
npm run dfs -- share video.mp4 --hours 24
npm run dfs -- rm video.mp4
npm run dfs -- status                  # nodes, zones, capacity, recent events
npm run dfs -- whoami
```

- `--master <url>` (or the `DFS_MASTER` env var) points the CLI at a remote cluster.
- `--gateway` sends bytes through the metadata server. Use it when the storage nodes can't be reached from your machine, as with Docker or a deployed single-container cluster.
- `DFS_TOKEN` and `DFS_PASSWORD` support scripts and CI.

## Deploying

### Single container (Render, Railway, Fly.io, any VPS)

The `Dockerfile` runs the whole cluster in one container, with the metadata server and storage nodes as separate processes. Only the metadata server's port is exposed, and everything goes through its gateway.

```bash
docker build -t chunkvault .
docker run -p 4000:4000 -e DFS_SECRET="$(openssl rand -base64 32)" -v chunkvault:/data chunkvault
```

- **Render (free plan, as used for the [live demo](https://chunkvault.onrender.com)):** *New → Web Service →* pick this repo, choose the **Docker** runtime and the **Free** instance, and set these environment variables: `DFS_SECRET` (click *Generate*), `NODES=4`, `ZONES=2`, `USER_QUOTA_MB=100`. Set the health check path to `/healthz`. There is no persistent disk on the free plan, so files reset on every restart.
- **Render (persistent):** *New → Blueprint →* pick this repo. `render.yaml` sets up the service, a generated `DFS_SECRET`, a health check and a persistent disk. The disk needs a paid instance. On the free plan, delete the `disk` block, but data will be wiped on each redeploy.
- **Railway / Fly.io:** deploy the Dockerfile, set `DFS_SECRET`, and mount a volume at `/data`. The platform's `PORT` is picked up automatically.

> A single container survives node *process* crashes, but not the loss of the machine itself. For real fault tolerance, run nodes on separate machines.

### One container per node

```bash
export DFS_SECRET=$(openssl rand -base64 32)
docker compose up --build          # metadata server + 4 nodes, each with its own volume
docker compose stop node2          # crash a node
docker compose start node2
```

### Separate machines

```bash
# machine A
DFS_SECRET=... HOST=0.0.0.0 PUBLIC_URL=http://a.example:4000 npm run master
# machines B, C, D ...
DFS_SECRET=... ZONE=rack-1 NODE_ID=node-b HOST=0.0.0.0 PUBLIC_URL=http://b.example:5000 \
  MASTER_URL=http://a.example:4000 npm run storage-node
```

Put the cluster behind HTTPS (Caddy, nginx or a cloud load balancer) before exposing it to the internet.

## Configuration

| Variable | Applies to | Default | Meaning |
|---|---|---|---|
| `DFS_SECRET` | all | generated into `data/secret.key` by `npm start` | Shared cluster secret. It signs sessions, grants and receipts, and authenticates node-to-master calls. **Required** when running the processes yourself. |
| `PORT` / `HOST` | all | 4000 / 127.0.0.1 | Listen address. Use `HOST=0.0.0.0` to accept other machines. |
| `PUBLIC_URL` | all | `http://HOST:PORT` | URL that others use to reach this process. |
| `DATA_DIR` / `DATA_ROOT` | process / `npm start` | `./data` | Where metadata and chunks are stored. |
| `NODES`, `ZONES` | `npm start` | 4, 2 | Cluster size for the launcher. |
| `REPLICATION` | master | 3 | Copies per chunk. |
| `WRITE_QUORUM` | master | 2 | Copies needed for a write to succeed. |
| `CHUNK_SIZE` | master | 1048576 | Chunk size in bytes. |
| `DEAD_AFTER_MS` | master | 6000 | Heartbeat timeout before a node is marked dead. |
| `REPAIR_MS` | master | 3000 | How often the repair loop runs. |
| `ALLOW_SIGNUP` | master | true | Set `false` to close registration after the admin exists. |
| `USER_QUOTA_MB` | master | 1024 | Storage per non-admin user. `0` means unlimited. |
| `ZONE`, `NODE_ID`, `MASTER_URL` | node | `default`, `node-<PORT>`, `http://127.0.0.1:4000` | Node identity and its metadata server. |
| `HEARTBEAT_MS`, `SCRUB_MS` | node | 2000, 30000 | Heartbeat and background-scrub intervals. |

## HTTP API

All endpoints are JSON unless noted. Authenticated endpoints take `Authorization: Bearer <token>`.

| Method & path | Who | What |
|---|---|---|
| `GET /healthz`, `GET /metrics` | anyone | Liveness check; Prometheus metrics |
| `GET /api/config` | anyone | Replication, chunk size, whether signup is open |
| `POST /api/auth/register`, `POST /api/auth/login` | anyone | `{username, password}` → `{token, user}` |
| `GET /api/auth/me` | user | Current user, usage and quota |
| `POST /api/upload?name=<file>` | user | Upload a raw request body through the gateway |
| `GET /api/files` | user | List files with replication health |
| `GET /api/files/:id` | user | Chunk locations with signed read grants |
| `DELETE /api/files/:id` | owner/admin | Delete a file |
| `GET /api/files/:id/link` | owner/admin | Presigned download URL valid for 1 hour |
| `GET /api/download/:id` | user or grant | Stream a file. Supports `Range` and `?inline=1`. |
| `GET/POST /api/files/:id/shares` | owner/admin | List or create share links: `{expiresInHours: 24 \| null}` |
| `DELETE /api/shares/:token` | owner/admin | Revoke a link |
| `GET /api/public/shares/:token[/download]` | anyone | Share metadata, or the file itself |
| `POST /api/chunks/allocate`, `POST /api/files` | user | Two-phase direct upload: allocate grants, then commit with receipts |
| `GET /api/nodes`, `GET /api/stats` | user | Cluster state |
| `POST /api/nodes/:id/fail` | admin | Simulate a crash or recovery: `{down: true\|false}` |

The storage nodes expose `PUT/GET /chunks/:sha256`, guarded by grants or the cluster secret, plus internal copy, delete and admin routes.

## Security model

- **Storage nodes trust only signed requests.** A client can read or write a chunk only with a short-lived HMAC **grant** that the metadata server issued for that exact chunk, like an S3 presigned URL. Node-to-node and master-to-node calls use the shared cluster secret.
- **Proof of possession for dedupe.** Content-addressed dedupe opens a known attack: anyone who knows a chunk's hash could "upload" it without having it, and then download someone else's data. ChunkVault blocks this. When the bytes really arrive, a node signs an **upload receipt**, and committing a file requires a receipt for every chunk the user doesn't already own. The upload can only be skipped for chunks the same user already stores.
- **Accounts.** Passwords are hashed with scrypt and compared in constant time. Login is rate-limited to 20 attempts per minute per IP. Session tokens are HMAC-signed and expire after 7 days. Unknown usernames take the same time as wrong passwords.
- **Isolation.** Users can't see, download, share or delete other users' files, and the API returns 404 rather than 403 so it doesn't confirm a file exists. The cluster event log never includes file names or usernames.
- **Browser hardening.** The app sets a strict Content-Security-Policy with no inline scripts, and `X-Content-Type-Options: nosniff`. Only safe types (images, video, audio, PDF, plain text) are served inline; SVG and HTML are always downloaded as attachments, so an upload can't run script in the app's origin.

What it does **not** do (yet): TLS (terminate it at a proxy), encryption at rest, or high availability for the metadata server.

## Testing

```bash
npm run typecheck
npm test       # 20 integration tests; each starts a real multi-node cluster on random ports
npm run demo
```

The tests cover:
- the ring and zone placement
- upload, download and byte ranges, including empty files
- node death and repair, corrupt replicas, and surplus trimming
- dedupe, the proof-of-upload attack, and garbage collection
- metadata restart and op-log compaction
- auth isolation, quotas and share-link expiry and revocation
- grant enforcement on nodes, the gateway and metrics

GitHub Actions runs all of these on every push, then builds and smoke-tests the Docker image.

## Project layout

```
src/
  master/      metadata server: API, placement, repair loop, op-log store
  node/        storage node: chunk store, pipeline forwarding, scrubber, heartbeats
  client/      DfsClient: parallel chunked upload, verified range download
  shared/      hash ring, auth (scrypt, HMAC tokens, grants), HTTP helpers, types
  cli.ts       command-line client
  cluster.ts   local launcher (one process per node)
public/        web dashboard and share page (vanilla JS, no build step)
scripts/demo.ts
test/cluster.test.ts
```

## Design trade-offs and limits

- **The metadata server is a single point of failure.** The op log makes it *durable* but not *highly available*. GFS had the same design, and HDFS later added standby NameNodes. The next step would be Raft over the op log.
- **Replication, not erasure coding.** 3× replication costs 200% extra storage but makes repair simple and fast. Reed-Solomon (6+3) would cost 50%, at the price of more complex reads and repairs.
- **Chunk locations live in memory only.** Like GFS, the metadata server rebuilds them from heartbeats instead of persisting them, so they can never drift from what is actually on disk.
- **Dedupe is per owner for proofs, global for storage.** Identical chunks from different users are stored once. A user still has to upload bytes they don't already own, to prove they have them.
- **Quotas count logical size,** not the replicated size on disk.

## Roadmap

- Raft-replicated metadata (no single point of failure)
- Erasure coding for cold data
- Resumable uploads and folders
- Encryption at rest with per-user keys
- S3-compatible API

## License

MIT
