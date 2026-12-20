import { hostname, tmpdir } from "node:os";
import path from "node:path";

export type Config = {
  endpoint: string;
  accessKey: string;
  secretKey: string;
  region: string;
  bucket: string;
  port: number;
  apiPort: number;
  host: string;
  token: string;
  workerId: string;
  pollMs: number;
  publicUrl: string;
  cacheDir: string;
  mcpTransport: "stdio" | "http";
  mcpHost: string;
  mcpPort: number;
  mcpToken: string;
  nodeId: string;
  queuePeers: { id: string; url: string }[];
  /** 队列对端文件，有就以它为准并定时重读。 */
  queuePeersFile: string;
  queuePeersPollMs: number;
  queueListen: boolean;
  queuePort: number;
  queueHost: string;
  concurrency: number;
  quota: number;
  ratePerMin: number;
  labels: string[] | null;
  retentionSec: number;
  autoscale: boolean;
  callbackAllow: string[];
  memoryMb: number;
};

function num(raw: string | undefined, fallback: number): number {
  if (!raw) return fallback;
  const value = Number(raw);
  return Number.isFinite(value) ? value : fallback;
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
  return {
    endpoint: (env.S3DFS_API_URL ?? "http://127.0.0.1:9000").replace(/\/$/, ""),
    accessKey: env.S3DFS_ACCESS_KEY ?? "",
    secretKey: env.S3DFS_SECRET_KEY ?? "",
    region: env.S3DFS_REGION ?? "us-east-1",
    bucket: env.STARDUST_BUCKET ?? "stardust",
    port: num(env.STARDUST_PORT, 9741),
    apiPort: num(env.STARDUST_API_PORT, 9740),
    host: env.STARDUST_HOST ?? "0.0.0.0",
    token: env.STARDUST_TOKEN ?? "",
    workerId: env.STARDUST_WORKER_ID || `${hostname()}-${process.pid}`,
    pollMs: Math.max(50, num(env.STARDUST_POLL_MS, 500)),
    publicUrl: (env.STARDUST_PUBLIC_URL || `http://127.0.0.1:${num(env.STARDUST_PORT, 9741)}`).replace(/\/$/, ""),
    cacheDir: env.STARDUST_CACHE || path.join(tmpdir(), "stardust-cache"),
    mcpTransport: env.STARDUST_MCP_TRANSPORT === "http" ? "http" : "stdio",
    mcpHost: env.STARDUST_MCP_HOST ?? "127.0.0.1",
    mcpPort: num(env.STARDUST_MCP_PORT, 9742),
    mcpToken: env.STARDUST_MCP_TOKEN || env.STARDUST_TOKEN || "",
    nodeId: env.STARDUST_NODE_ID || hostname(),
    queuePeers: parsePeers(env.STARDUST_QUEUE_PEERS),
    queuePeersFile: env.STARDUST_QUEUE_PEERS_FILE?.trim() || "",
    queuePeersPollMs: Math.max(200, num(env.STARDUST_QUEUE_PEERS_POLL_MS, 5000)),
    queueListen: env.STARDUST_QUEUE_LISTEN === "1",
    queuePort: num(env.STARDUST_QUEUE_PORT, 9750),
    queueHost: env.STARDUST_QUEUE_HOST ?? "0.0.0.0",
    concurrency: Math.max(1, Math.min(32, num(env.STARDUST_CONCURRENCY, 1))),
    quota: Math.max(0, num(env.STARDUST_QUOTA, 0)),
    ratePerMin: Math.max(0, num(env.STARDUST_RATE_PER_MIN, 0)),
    labels: env.STARDUST_LABELS ? env.STARDUST_LABELS.split(",").map((item) => item.trim()).filter(Boolean) : null,
    retentionSec: Math.max(0, num(env.STARDUST_RETENTION_SEC, 7 * 24 * 3600)),
    autoscale: env.STARDUST_AUTOSCALE === "1",
    callbackAllow: (env.STARDUST_CALLBACK_ALLOW ?? "").split(",").map((item) => item.trim().toLowerCase()).filter(Boolean),
    memoryMb: Math.max(0, num(env.STARDUST_MEMORY_MB, 0)),
  };
}

function parsePeers(raw: string | undefined): { id: string; url: string }[] {
  if (!raw) return [];
  return raw
    .split(",")
    .map((part) => part.trim())
    .filter(Boolean)
    .map((part) => {
      const eq = part.indexOf("=");
      return { id: part.slice(0, eq), url: part.slice(eq + 1).replace(/\/$/, "") };
    })
    .filter((peer) => peer.id && peer.url);
}
