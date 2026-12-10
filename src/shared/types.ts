/** Wire types shared by the metadata server, storage nodes and clients. */

export interface NodeRef {
  id: string;
  url: string;
  zone: string;
}

export interface FileMeta {
  id: string;
  name: string;
  size: number;
  mime: string;
  /** Username of the owner. Empty for files created before accounts existed (admin-only). */
  owner: string;
  /** Chunk ids in file order. A chunk id is the SHA-256 of its content. */
  chunks: string[];
  chunkSizes: number[];
  createdAt: string;
}

export interface ChunkLocation {
  id: string;
  /** Live replicas currently holding this chunk. */
  nodes: NodeRef[];
  /** Signed, short-lived read grant the storage nodes will accept for this chunk. */
  grant: string;
}

export interface FileInfo extends FileMeta {
  locations: ChunkLocation[];
}

/**
 * healthy:          every chunk has the full replication factor
 * degraded:         fewer copies than the target, but as many as the live nodes allow
 * under-replicated: fewer copies than the live nodes allow; repair is in progress
 * unavailable:      some chunk has no live copy
 */
export type Health = 'healthy' | 'degraded' | 'under-replicated' | 'unavailable';

export interface FileSummary extends FileMeta {
  /** Fewest live replicas held by any one of the file's chunks. */
  minReplicas: number;
  health: Health;
  shares: number;
}

export interface Heartbeat {
  id: string;
  url: string;
  zone: string;
  chunks: string[];
  bytes: number;
}

export interface HeartbeatReply {
  /** Chunks the node should delete (garbage or surplus replicas). */
  deleteChunks: string[];
}

export interface AllocateReply {
  /** True when enough live replicas of this exact content already exist (deduplication). */
  alreadyStored: boolean;
  nodes: NodeRef[];
  /** Signed, short-lived write grant for this chunk. */
  grant: string;
}

export interface PutReply {
  /** Ids of the nodes that now hold the chunk, in pipeline order. */
  stored: string[];
  errors: string[];
  /** Proof that the head node stored and verified the chunk under the client's write grant. */
  receipt?: string;
}

export interface CommitChunk {
  id: string;
  size: number;
  nodes: string[];
  receipt?: string;
}

export interface ClusterConfig {
  chunkSize: number;
  replication: number;
  writeQuorum: number;
  allowSignup: boolean;
}

export interface NodeStatus {
  id: string;
  url: string;
  zone: string;
  alive: boolean;
  lastSeenMsAgo: number;
  chunks: number;
  bytes: number;
}

export interface ClusterEvent {
  time: number;
  level: 'info' | 'warn' | 'error';
  msg: string;
}

export interface ClusterStats {
  config: ClusterConfig;
  nodes: NodeStatus[];
  files: number;
  users: number;
  /** Sum of file sizes as users see them. */
  logicalBytes: number;
  /** Bytes on disk across all live nodes, replicas included. */
  storedBytes: number;
  chunks: number;
  underReplicated: number;
  lost: number;
  repairs: number;
  uptimeMs: number;
  events: ClusterEvent[];
}

export type Role = 'admin' | 'user';

export interface PublicUser {
  username: string;
  role: Role;
  createdAt: string;
  usedBytes: number;
  quotaBytes: number | null;
}

export interface AuthReply {
  token: string;
  user: PublicUser;
}

export interface ShareInfo {
  token: string;
  fileId: string;
  /** Path of the public page, e.g. /s/<token>. Prefix with the server's origin. */
  path: string;
  createdAt: string;
  expiresAt: string | null;
  downloads: number;
}

export interface PublicShare {
  name: string;
  size: number;
  mime: string;
  owner: string;
  createdAt: string;
  expiresAt: string | null;
}
