import { loadConfig, type Config } from "./config.js";
import { Catalog } from "./coord/catalog.js";
import { ServerClock } from "./coord/clock.js";
import { JobStore } from "./coord/store.js";
import { NodeAuth, NodeSigner, loadPrivateKey, publicKeyFromBase64 } from "./coord/node-auth.js";
import { CronStore } from "./coord/cron.js";
import { ChordQueue, readQueuePeersFile } from "./queue/chord.js";
import { tlsFetch } from "./tls.js";
import { seedNeoProgram } from "./sample/neo.js";
import { S3ObjectStore } from "./s3/client.js";
import { startFixture } from "./s3/fixture.js";
import type { ObjectStore } from "./s3/store.js";

export type Connected = {
  cfg: Config;
  jobs: JobStore;
  catalog: Catalog;
  cron: CronStore;
  clock: ServerClock;
  endpoint: string;
  fallback: boolean;
  /** 配了 STARDUST_NODE_CA 才有：核对节点凭证。 */
  nodeAuth?: NodeAuth;
  /** 配了 STARDUST_NODE_KEY_FILE 才有：给本机的领取和心跳签名。 */
  signer?: NodeSigner;
};

export async function openRuntime(env: NodeJS.ProcessEnv = process.env): Promise<Connected> {
  const cfg = loadConfig(env);
  if (env.STARDUST_REQUIRE_S3DFS === "1" && !cfg.token) {
    throw new Error("生产模式要设置 STARDUST_TOKEN");
  }
  if (env.STARDUST_REQUIRE_S3DFS === "1" && cfg.queueListen && cfg.queueHost === "0.0.0.0") {
    throw new Error("生产模式要设置 STARDUST_QUEUE_HOST 为本机内网地址");
  }
  const connected = await connectStore(cfg, env);
  const clock = new ServerClock();
  await syncClock(clock, connected.endpoint);
  const { nodeAuth, signer } = openNodeAuth(env, connected.store, cfg.bucket, cfg.workerId, () => clock.now());
  let queue: ChordQueue | undefined;
  // 对端文件由部署方跟着成员变化改写；有文件时以文件为准，按 STARDUST_QUEUE_PEERS_POLL_MS 重读。
  const peers = (cfg.queuePeersFile && readQueuePeersFile(cfg.queuePeersFile)) || cfg.queuePeers;
  if (cfg.queuePeersFile && peers.length === 0) throw new Error(`队列对端文件 ${cfg.queuePeersFile} 读不到对端`);
  if (peers.length > 0) {
    queue = new ChordQueue(peers, cfg.nodeId, undefined, cfg.token);
    queue.auth = { signer, verifier: nodeAuth };
    if (cfg.queueListen) await queue.listen(cfg.queuePort, cfg.queueHost);
    if (cfg.queuePeersFile) queue.followPeersFile(cfg.queuePeersFile, cfg.queuePeersPollMs, () => clock.now());
  }
  const jobs = new JobStore({
    objects: connected.store,
    bucket: cfg.bucket,
    queue,
    quota: cfg.quota,
    ratePerMin: cfg.ratePerMin,
    labels: cfg.labels,
    callbackAllow: cfg.callbackAllow,
  });
  const retireSec = Number(env.STARDUST_WORKER_RETIRE_SEC ?? "");
  const catalog = new Catalog(connected.store, cfg.bucket, () => clock.now(), {
    ...(Number.isFinite(retireSec) && retireSec > 0 ? { retireMs: retireSec * 1000 } : {}),
    auth: nodeAuth,
    signer,
  });
  const cron = new CronStore(connected.store, cfg.bucket);
  await jobs.open();
  if (cfg.queueListen) {
    const restored = await jobs.restoreQueue();
    if (restored > 0) console.log(`从 s3dfs 恢复了 ${restored} 个队列任务`);
  }
  return {
    cfg,
    jobs,
    catalog,
    cron,
    clock,
    endpoint: connected.endpoint,
    fallback: connected.fallback || env.STARDUST_EPHEMERAL === "1",
    nodeAuth,
    signer,
  };
}

function openNodeAuth(
  env: NodeJS.ProcessEnv,
  store: ObjectStore,
  bucket: string,
  workerId: string,
  now: () => number,
): { nodeAuth?: NodeAuth; signer?: NodeSigner } {
  const ca = env.STARDUST_NODE_CA?.trim();
  const keyFile = env.STARDUST_NODE_KEY_FILE?.trim();
  if (!ca) {
    if (keyFile) throw new Error("配了 STARDUST_NODE_KEY_FILE 就要同时配 STARDUST_NODE_CA");
    return {};
  }
  let caKey;
  try {
    caKey = publicKeyFromBase64(ca);
  } catch {
    throw new Error("STARDUST_NODE_CA 不是合法的公钥（要 base64 的 SPKI DER）");
  }
  const nodeAuth = new NodeAuth(store, bucket, caKey, now);
  if (!keyFile) return { nodeAuth };
  return { nodeAuth, signer: new NodeSigner(nodeAuth, workerId, loadPrivateKey(keyFile), now) };
}

export async function seedSample(catalog: Catalog, log: (line: string) => void = console.error): Promise<void> {
  try {
    const seeded = await seedNeoProgram(catalog);
    if (seeded) log("已登记示例程序 bin/neo（NeoAgent，默认 dag run show_time）");
  } catch (err) {
    log(`示例程序 neo 没有登记：${err instanceof Error ? err.message : err}`);
  }
}

export async function connectStore(cfg: Config, env: NodeJS.ProcessEnv = process.env): Promise<{ store: ObjectStore; endpoint: string; fallback: boolean }> {
  const client = (endpoint: string) =>
    new S3ObjectStore({
      endpoint,
      accessKey: cfg.accessKey,
      secretKey: cfg.secretKey,
      region: cfg.region,
    });
  if (await reachable(cfg.endpoint)) return { store: client(cfg.endpoint), endpoint: cfg.endpoint, fallback: false };
  if (env.STARDUST_REQUIRE_S3DFS === "1") throw new Error(`连不上 s3dfs：${cfg.endpoint}`);
  const fixture = await startFixture({
    accessKey: cfg.accessKey,
    secretKey: cfg.secretKey,
    region: cfg.region,
  });
  return { store: client(fixture.url), endpoint: fixture.url, fallback: true };
}

export type S3Probe = {
  ok: boolean;
  ms: number;
  indexOk: boolean | null;
  /** 服务器返回的 Date 头，用来对时。 */
  serverDate: string | null;
  sentAt: number;
  receivedAt: number;
};

/** 健康检查可能要拼很大的丢失列表。进程有响应就算连上；只有 indexOk 明确为 false 才算索引不可用。 */
export async function probeS3dfs(endpoint: string, timeoutMs = 8000, local: () => number = () => Date.now()): Promise<S3Probe> {
  const started = Date.now();
  const sentAt = local();
  try {
    const res = await tlsFetch(`${endpoint.replace(/\/$/, "")}/_s3dfs/health`, { signal: AbortSignal.timeout(timeoutMs) });
    const receivedAt = local();
    const ms = Date.now() - started;
    const serverDate = res.headers.get("date");
    if (res.status !== 503) return { ok: true, ms, indexOk: null, serverDate, sentAt, receivedAt };
    let indexOk: boolean | null = null;
    try {
      const body = (await res.json()) as { indexOk?: boolean };
      if (body.indexOk === true) indexOk = true;
      else if (body.indexOk === false) indexOk = false;
    } catch {
      indexOk = null;
    }
    return { ok: indexOk !== false, ms, indexOk, serverDate, sentAt, receivedAt };
  } catch {
    return { ok: false, ms: Date.now() - started, indexOk: null, serverDate: null, sentAt, receivedAt: local() };
  }
}

/** 进程里共用一只对过时的时钟，每 30 秒按 s3dfs 的 Date 头重对一次。 */
export async function syncClock(clock: ServerClock, endpoint: string, everyMs = 30_000): Promise<() => void> {
  const once = async () => {
    const probe = await probeS3dfs(endpoint, 2000, () => clock.localNow());
    clock.observe(probe.serverDate, probe.sentAt, probe.receivedAt);
  };
  await once();
  const timer = setInterval(() => void once().catch(() => undefined), everyMs);
  timer.unref();
  return () => clearInterval(timer);
}

async function reachable(endpoint: string): Promise<boolean> {
  return (await probeS3dfs(endpoint)).ok;
}
